const std = @import("std");
const mongo = @import("mongo");

const usage =
    \\MultiforaDB — lightweight MongoDB-compatible document database
    \\
    \\usage: multiforadb [options]
    \\  --port <n>    listen port (default 27017)
    \\  --auth        require SCRAM authentication (see docs/M7_AUTH_DESIGN_REVIEW.md)
    \\  --bind <ip>   bind address (default 127.0.0.1)
    \\  --db <path>   database file (default multiforadb.log)
    \\  --repl-set <name>       call itself a replica set member (default
    \\                          "multifora"; empty stays a standalone)
    \\  --ttl-sweep-secs <n>
    \\                seconds between TTL index sweeps (default 60, 0 disables)
    \\  --cursor-timeout-ms <n>
    \\                idle milliseconds before an open cursor is reaped
    \\                (default 600000, matching MongoDB's cursorTimeoutMillis;
    \\                0 disables expiry)
    \\  --cursor-sweep-secs <n>
    \\                seconds between idle-cursor sweeps (default 4, matching
    \\                MongoDB's clientCursorMonitorFrequencySecs; 0 disables)
    \\  --max-open-cursors <n>
    \\                cursor registry capacity (default 4096). At capacity the
    \\                least recently used cursor is evicted, and its client
    \\                sees CursorNotFound -- the same answer an idle timeout
    \\                gives, which every driver already handles.
    \\  --change-stream-events <n>
    \\                events the change-stream feed keeps (default 1024). A
    \\                watcher that falls further behind is answered
    \\                ChangeStreamHistoryLost (286), which is mongod's answer
    \\                for a token outside its oplog window.
    \\  --change-stream-bytes <bytes>
    \\                bytes those events may occupy; suffixes k/m/g (default
    \\                4m). Two bounds because they bound different mistakes: a
    \\                burst of tiny deletes exhausts the count, one 16 MB
    \\                document exhausts the bytes.
    \\  --compact-threshold <bytes>
    \\                minimum log bytes between compactions; suffixes k/m/g
    \\                (default 16m). The actual trigger also scales with the
    \\                live data size, so total rewrite traffic stays linear
    \\                no matter how large the collection grows.
    \\  --help        show this help
    \\  --version     print the version and exit, opening nothing
    \\
;

/// `--version`'s entire output. Comptime, because the version is a comptime
/// constant and this way there is no buffer to size and no format call to fail.
///
/// One line, on stdout, and the shape is a contract: install.sh reads the
/// version out of field 2 to decide whether an upgrade is needed. Nothing may be
/// appended before it -- no build date, no target triple.
const version_line = "multiforadb " ++ mongo.commands.multifora_version ++ "\n";

/// `Engine.open`'s failures reached the user as a bare error name, and the one
/// they actually hit said nothing usable: `--db ~/multifora/data.log` with no
/// `~/multifora` answered `error: FileNotFound` -- naming neither the path nor
/// the missing directory, on the very command install.sh prints.
///
/// The server does not create the parent directory, and that is deliberate:
/// mongod does not create its `dbpath` either, and silently creating a tree for
/// a mistyped path is how a database ends up somewhere nobody meant. So the
/// answer has to carry the remedy instead.
fn open_failed(err: anyerror, db_path: []const u8) noreturn {
    std.debug.print("multiforadb: cannot open database '{s}': {s}\n", .{
        db_path,
        @errorName(err),
    });
    if (err == error.FileNotFound) {
        if (std.fs.path.dirname(db_path)) |dir| {
            std.debug.print("  the directory '{s}' does not exist, and the server does" ++
                " not create it:\n    mkdir -p {s}\n", .{ dir, dir });
        }
    }
    std.process.exit(1);
}

/// Parse a size with k/m/g suffix ("16m", "1g", "512k"), or null.
fn parse_size_suffix(v: []const u8) ?u64 {
    const s = std.mem.trim(u8, v, " \t");
    if (s.len == 0) return null;
    var mult: u64 = 1;
    var num_part = s;
    switch (s[s.len - 1]) {
        'k', 'K' => {
            mult = 1024;
            num_part = s[0 .. s.len - 1];
        },
        'm', 'M' => {
            mult = 1024 * 1024;
            num_part = s[0 .. s.len - 1];
        },
        'g', 'G' => {
            mult = 1024 * 1024 * 1024;
            num_part = s[0 .. s.len - 1];
        },
        else => {},
    }
    const n = std.fmt.parseInt(u64, num_part, 10) catch return null;
    return n * mult;
}

/// Everything the CLI can set. Parsed apart from `main` so the option table has
/// room to grow without main outgrowing the 70-line limit.
const Options = struct {
    port: u16 = 27017,
    bind_ip: []const u8 = "127.0.0.1",
    db_path: []const u8 = "multiforadb.log",
    ttl_sweep_secs: i64 = 60,
    repl_set: []const u8 = "multifora",
    /// `--auth`: every connection must prove a user before it may do more than
    /// `ping`, `hello` and `isMaster`.
    auth: bool = false,
    compact_threshold: u64 = 16 * 1024 * 1024,
    change_stream_events: usize = mongo.feed.default_capacity,
    change_stream_bytes: usize = mongo.feed.default_max_bytes,
    cursor_timeout_ms: i64 = mongo.cursor.default_idle_timeout_ms,
    cursor_sweep_secs: i64 = 4,
    max_open_cursors: u32 = mongo.cursor.default_capacity,
    /// Set when --help was given: print usage and exit without opening anything.
    help: bool = false,
    /// `--version`: print the version and exit. Answered before the engine opens,
    /// so asking an installed binary what it is never creates a database file --
    /// which is the whole reason install.sh can ask.
    version: bool = false,
};

pub fn main(init: std.process.Init) !void {
    const opts = try parse_args(init) orelse {
        try std.Io.File.writeStreamingAll(.stdout(), init.io, usage);
        return;
    };

    // Before Engine.open: a version query must not create, touch or lock a
    // database file. `multiforadb --version` in a directory is otherwise a
    // command that leaves two files behind.
    if (opts.version) {
        try std.Io.File.writeStreamingAll(.stdout(), init.io, version_line);
        return;
    }

    const oid_gen = mongo.bson.ObjectIdGen.init(init.io);
    var engine = mongo.db.Engine.open(init.gpa, init.io, opts.db_path) catch |err| {
        open_failed(err, opts.db_path);
    };
    defer engine.deinit();
    engine.compact_threshold = opts.compact_threshold;
    // The engine builds its registry with the defaults so an embedded caller
    // needs no configuration; the CLI replaces it when asked for something else.
    try engine.reconfigure_cursors(opts.max_open_cursors, opts.cursor_timeout_ms);
    engine.reconfigure_feed(opts.change_stream_events, opts.change_stream_bytes);
    std.debug.print("multiforadb v{s}: opened database '{s}' (compact threshold {d})\n", .{
        mongo.commands.multifora_version,
        opts.db_path,
        opts.compact_threshold,
    });

    var server = mongo.server.Server{
        .gpa = init.gpa,
        .port = opts.port,
        .bind_ip = opts.bind_ip,
        .oid_gen = oid_gen,
        .connection_counter = .init(1),
        .engine = &engine,
        .start_time = std.Io.Timestamp.now(init.io, .real),
        .ttl_sweep_secs = opts.ttl_sweep_secs,
        .repl_set = opts.repl_set,
        .auth_required = opts.auth,
        .cursor_sweep_secs = opts.cursor_sweep_secs,
    };
    try server.run();
}

/// Null means --help: the caller prints usage and exits.
fn parse_args(init: std.process.Init) !?Options {
    var o = Options{};
    var it = std.process.Args.Iterator.init(init.minimal.args);
    defer it.deinit();
    _ = it.next(); // program name
    while (it.next()) |arg| {
        if (std.mem.eql(u8, arg, "--port")) {
            const v = it.next() orelse return error.MissingValue;
            o.port = std.fmt.parseInt(u16, v, 10) catch {
                std.debug.print("multiforadb: invalid port '{s}'\n", .{v});
                return error.InvalidPort;
            };
        } else if (std.mem.eql(u8, arg, "--bind")) {
            o.bind_ip = it.next() orelse return error.MissingValue;
        } else if (std.mem.eql(u8, arg, "--db")) {
            o.db_path = it.next() orelse return error.MissingValue;
        } else if (std.mem.eql(u8, arg, "--repl-set")) {
            o.repl_set = it.next() orelse return error.MissingValue;
        } else if (std.mem.eql(u8, arg, "--auth")) {
            // No value: the flag's presence is the setting, like mongod's.
            o.auth = true;
        } else if (std.mem.eql(u8, arg, "--ttl-sweep-secs")) {
            const v = it.next() orelse return error.MissingValue;
            // i64 is the width std.Io.Duration.fromSeconds takes, so the value
            // reaches the sweeper without a cast; negatives are the only thing
            // parseInt would otherwise let through.
            o.ttl_sweep_secs = std.fmt.parseInt(i64, v, 10) catch -1;
            if (o.ttl_sweep_secs < 0) {
                std.debug.print("multiforadb: invalid ttl sweep interval '{s}'\n", .{v});
                return error.InvalidTtlSweepSecs;
            }
        } else if (std.mem.eql(u8, arg, "--compact-threshold")) {
            const v = it.next() orelse return error.MissingValue;
            const parsed = parse_size_suffix(v) orelse {
                std.debug.print("multiforadb: invalid compact threshold '{s}'\n", .{v});
                return error.InvalidCompactThreshold;
            };
            if (parsed < 1024 * 1024) {
                std.debug.print("multiforadb: compact threshold must be at least 1m\n", .{});
                return error.InvalidCompactThreshold;
            }
            o.compact_threshold = parsed;
        } else if (std.mem.eql(u8, arg, "--help") or std.mem.eql(u8, arg, "-h")) {
            return null;
        } else if (std.mem.eql(u8, arg, "--version")) {
            // No value, and it wins over everything else on the line: main
            // answers it and returns before it opens anything.
            o.version = true;
        } else if (try parse_cursor_flag(arg, &it, &o)) {
            // Handled: one of the cursor-registry flags.
        } else {
            std.debug.print("multiforadb: unknown option '{s}'\n{s}", .{ arg, usage });
            return error.UnknownOption;
        }
    }
    return o;
}

/// The cursor-registry flags, grouped so `parse_args` stays one flat table of
/// options. Returns whether `arg` was one of them; consumes its value if so.
fn parse_cursor_flag(arg: []const u8, it: *std.process.Args.Iterator, o: *Options) !bool {
    if (std.mem.eql(u8, arg, "--cursor-timeout-ms")) {
        const v = it.next() orelse return error.MissingValue;
        o.cursor_timeout_ms = std.fmt.parseInt(i64, v, 10) catch -1;
        if (o.cursor_timeout_ms < 0) {
            std.debug.print("multiforadb: invalid cursor timeout '{s}'\n", .{v});
            return error.InvalidCursorTimeout;
        }
    } else if (std.mem.eql(u8, arg, "--cursor-sweep-secs")) {
        const v = it.next() orelse return error.MissingValue;
        o.cursor_sweep_secs = std.fmt.parseInt(i64, v, 10) catch -1;
        if (o.cursor_sweep_secs < 0) {
            std.debug.print("multiforadb: invalid cursor sweep interval '{s}'\n", .{v});
            return error.InvalidCursorSweepSecs;
        }
    } else if (std.mem.eql(u8, arg, "--change-stream-events")) {
        const v = it.next() orelse return error.MissingValue;
        o.change_stream_events = std.fmt.parseInt(usize, v, 10) catch 0;
        if (o.change_stream_events == 0) {
            std.debug.print("multiforadb: invalid change stream event count '{s}'\n", .{v});
            return error.InvalidChangeStreamEvents;
        }
    } else if (std.mem.eql(u8, arg, "--change-stream-bytes")) {
        const v = it.next() orelse return error.MissingValue;
        o.change_stream_bytes = @intCast(parse_size_suffix(v) orelse 0);
        if (o.change_stream_bytes == 0) {
            std.debug.print("multiforadb: invalid change stream byte budget '{s}'\n", .{v});
            return error.InvalidChangeStreamBytes;
        }
    } else if (std.mem.eql(u8, arg, "--max-open-cursors")) {
        const v = it.next() orelse return error.MissingValue;
        o.max_open_cursors = std.fmt.parseInt(u32, v, 10) catch 0;
        if (o.max_open_cursors == 0 or o.max_open_cursors > mongo.cursor.max_capacity) {
            std.debug.print("multiforadb: invalid max open cursors '{s}'\n", .{v});
            return error.InvalidMaxOpenCursors;
        }
    } else {
        return false;
    }
    return true;
}
