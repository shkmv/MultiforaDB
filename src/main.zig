const std = @import("std");
const mongo = @import("mongo");
const log = mongo.log;

/// Route every `std.log` line through this project's logger.
///
/// `log_level` stays wide open at compile time and the real filter is
/// `log.min_level`, a runtime value -- `--log-level` has to work on a binary
/// somebody installed, not on one they rebuilt.
pub const std_options: std.Options = .{
    .log_level = .debug,
    .logFn = log.log_fn,
};

const usage =
    \\MultiforaDB — lightweight MongoDB-compatible document database
    \\
    \\usage: multiforadb [options]
    \\  --port <n>    listen port (default 27017)
    \\  --auth        require SCRAM authentication (see docs/M7_AUTH_DESIGN_REVIEW.md)
    \\  --bootstrap-user <name>
    \\                with --auth and no users yet, create this user (root on
    \\                admin) at startup -- on a replica set member, accept it as a
    \\                root login until the set has users; its password is read
    \\                from MULTIFORADB_BOOTSTRAP_PASSWORD, never the command line
    \\  --bind <ip>   bind address (default 127.0.0.1)
    \\  --db <path>   database file (default multiforadb.log)
    \\  --repl-set <name>       call itself a replica set member (default
    \\                          "multifora"; empty stays a standalone)
    \\  --key-file <path>
    \\                be a real replica set member: peers prove this shared key,
    \\                every write is journaled and replicated, and the set is
    \\                created with replSetInitiate. Without it the server is a
    \\                single node that advertises a set of one.
    \\  --repl-host <host:port>
    \\                this member's address as the set config names it
    \\                (default <bind>:<port>)
    \\  --enable-test-commands
    \\                accept configureFailPoint (failCommand, stopReplProducer),
    \\                as mongod's enableTestCommands does. Never in production.
    \\  --repl-journal-max <bytes>
    \\                bound on the retained replication journal; suffixes
    \\                k/m/g (default 64g). At the bound writes are refused.
    \\  --repl-snapshot-threshold <bytes>
    \\                automatic journal compaction floor; k/m/g (default 256m,
    \\                0 disables). Scales with image size within journal headroom.
    \\  --repl-snapshot-max <bytes>
    \\                maximum local/received image size; k/m/g (default 128g).
    \\  --repl-snapshot-idle-ms <n>
    \\                idle transfer lease (default 30000, range 1000..3600000).
    \\  --repl-snapshot-lifetime-ms <n>
    \\                absolute transfer lease (default 3600000, at least idle,
    \\                at most 604800000). These settings apply with --key-file.
    \\  --ttl-sweep-secs <n>
    \\                seconds between TTL index sweeps (default 60, 0 disables)
    \\  --cursor-timeout-ms <n>
    \\                idle milliseconds before an open cursor is reaped
    \\                (default 600000, matching MongoDB's cursorTimeoutMillis;
    \\                0 disables expiry)
    \\  --cursor-sweep-secs <n>
    \\                seconds between idle-cursor sweeps (default 4, matching
    \\                MongoDB's clientCursorMonitorFrequencySecs; 0 disables)
    \\  --config <path>
    \\                read options from a file first; anything on the command
    \\                line overrides it. One flag per line, exactly as typed
    \\                here, '#' starts a comment.
    \\  --drain-ms <n>
    \\                on SIGTERM/SIGINT, milliseconds to wait for open
    \\                connections before checkpointing and exiting (default
    \\                10000). Keep it under the supervisor's stop timeout.
    \\  --log-level <lvl>
    \\                debug, info, warn or error (default info)
    \\  --log-file <path>
    \\                append log lines to a file instead of stderr. No rotation:
    \\                use logrotate with copytruncate, or a supervisor.
    \\  --max-connections <n>
    \\                most connections served at once (default 1024). Past it a
    \\                connection is accepted and closed with no reply, which is
    \\                what mongod does at maxIncomingConnections.
    \\  --handshake-timeout-ms <n>
    \\                milliseconds a connection may stay silent before it is
    \\                closed (default 30000, 0 disables). Times the handshake
    \\                only: once a client has sent a message it may idle for
    \\                as long as it likes, which is what driver pools do.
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
/// Take `<db>.lock` exclusively or refuse to start. A sidecar rather than the
/// log itself, because compaction renames the log and a lock on the renamed
/// inode would no longer guard the path.
fn lock_database(io: std.Io, db_path: []const u8) void {
    var buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const path = std.fmt.bufPrint(&buf, "{s}.lock", .{db_path}) catch {
        open_failed(error.NameTooLong, db_path);
    };
    const file = std.Io.Dir.cwd().createFile(io, path, .{ .truncate = false }) catch |err| {
        open_failed(err, db_path);
    };
    const held = file.tryLock(io, .exclusive) catch |err| open_failed(err, db_path);
    if (!held) {
        std.debug.print(
            "multiforadb: cannot open database '{s}': another process holds '{s}'\n",
            .{ db_path, path },
        );
        std.process.exit(1);
    }
}

fn open_failed(err: anyerror, db_path: []const u8) noreturn {
    std.debug.print("multiforadb: cannot open database '{s}': {s}\n", .{
        db_path,
        @errorName(err),
    });
    // **A format mismatch and a corrupt file answer the same error**, and only
    // one of them has a remedy. `pager.zig` checks its version byte for strict
    // equality and returns `InvalidDataFile` either way, so without this the
    // person who upgraded is told exactly what the person with a damaged disk
    // is told. There is no migration tool -- see the compatibility statement in
    // README -- so the remedy is the honest one: keep the old binary.
    if (err == error.InvalidDataFile) {
        std.debug.print(
            "  the data file is not one this build can read. Either it is damaged,\n" ++
                "  or it was written by a different on-disk format version.\n" ++
                "  There is no in-place upgrade: if this database was working under an\n" ++
                "  older multiforadb, go back to that binary and dump it with mongodump\n" ++
                "  before upgrading. '{s}.data' is the file in question.\n",
            .{db_path},
        );
    }
    if (err == error.DatabaseMismatch) {
        // **Not "move the .data aside and replay".** A checkpoint truncates the
        // log (`db.zig:7`), so below the watermark the data file is the only
        // copy and discarding it discards the database. The only safe remedy is
        // to find the matching file.
        std.debug.print(
            "  '{s}' and '{s}.data' are from different databases: the data file records\n" ++
                "  the uuid of the log it belongs to, and these two disagree. Find the\n" ++
                "  matching pair -- do NOT delete the .data to force a replay, because a\n" ++
                "  checkpoint truncates the log and the .data is the only copy of\n" ++
                "  everything below the last watermark.\n",
            .{ db_path, db_path },
        );
    }
    if (err == error.FileNotFound) {
        if (std.fs.path.dirname(db_path)) |dir| {
            std.debug.print("  the directory '{s}' does not exist, and the server does" ++
                " not create it:\n    mkdir -p {s}\n", .{ dir, dir });
        }
    }
    std.process.exit(1);
}

/// Whether a bind address only reachable from this machine.
///
/// Deliberately narrow: anything this cannot prove is loopback is treated as a
/// network address. `0.0.0.0` and `::` are the cases that matter and both are
/// correctly *not* loopback -- they bind every interface, loopback included.
fn is_loopback_bind(ip: []const u8) bool {
    if (std.mem.eql(u8, ip, "::1")) return true;
    // The whole of 127.0.0.0/8, which is what the kernel treats as loopback,
    // not just 127.0.0.1.
    if (std.mem.startsWith(u8, ip, "127.")) return true;
    return false;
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
    return std.math.mul(u64, n, mult) catch null;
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
    /// `--bootstrap-user`: with `--auth` and no users, create this one (root on
    /// admin) at startup, its password from `bootstrap_password_env`.
    bootstrap_user: ?[]const u8 = null,
    /// `--key-file`: cluster mode (docs/P4_CLUSTER_DESIGN_REVIEW.md).
    key_file: ?[]const u8 = null,
    enable_test_commands: bool = false,
    repl_host: ?[]const u8 = null,
    repl_journal_max: u64 = mongo.repl_node.default_journal_bytes_max,
    snapshot_policy: mongo.repl_snapshot_policy.Policy = .{},
    compact_threshold: u64 = 16 * 1024 * 1024,
    change_stream_events: usize = mongo.feed.default_capacity,
    change_stream_bytes: usize = mongo.feed.default_max_bytes,
    cursor_timeout_ms: i64 = mongo.cursor.default_idle_timeout_ms,
    cursor_sweep_secs: i64 = 4,
    max_open_cursors: u32 = mongo.cursor.default_capacity,
    max_connections: u32 = mongo.server.default_max_connections,
    drain_ms: i64 = mongo.server.default_drain_ms,
    log_level: mongo.log.Level = .info,
    log_file: ?[]const u8 = null,
    handshake_timeout_ms: i64 = mongo.server.default_handshake_timeout_ms,
    /// Set when --help was given: print usage and exit without opening anything.
    help: bool = false,
    /// `--version`: print the version and exit. Answered before the engine opens,
    /// so asking an installed binary what it is never creates a database file --
    /// which is the whole reason install.sh can ask.
    version: bool = false,
};

pub fn main(init: std.process.Init) !void {
    // Before anything that might log: a line written before the clock arrives
    // is written without a timestamp, which is honest but not useful.
    log.set_clock(init.io);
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

    log.set_level(opts.log_level);
    if (opts.log_file) |path| {
        log.set_file(init.io, path) catch |err| {
            // Refused rather than silently kept on stderr: an operator who
            // asked for a log file and got stderr finds out when they go
            // looking for the file after an incident.
            std.debug.print("multiforadb: cannot open log file '{s}': {s}\n", .{
                path,
                @errorName(err),
            });
            std.process.exit(1);
        };
    }
    defer log.close_file(init.io);

    // Held until exit, which is what releases it: a second process on the same
    // files would interleave two writers into one log and one mmap'd data file.
    lock_database(init.io, opts.db_path);

    const oid_gen = mongo.bson.ObjectIdGen.init(init.io);
    // Cluster mode opens its Engine itself -- once it has a config, and again
    // after a rollback -- so it owns this storage; otherwise it is opened here.
    var engine: mongo.db.Engine = undefined;
    const node = try open_cluster_member(init, &opts, &engine);
    defer if (node) |n| n.deinit() else engine.deinit();
    if (node == null) {
        engine = mongo.db.Engine.open(init.gpa, init.io, opts.db_path) catch |err| {
            open_failed(err, opts.db_path);
        };
        engine.compact_threshold = opts.compact_threshold;
        // The engine builds its registry with the defaults so an embedded caller
        // needs no configuration; the CLI replaces it when asked for something else.
        try engine.reconfigure_cursors(opts.max_open_cursors, opts.cursor_timeout_ms);
        engine.reconfigure_feed(opts.change_stream_events, opts.change_stream_bytes);
    }
    std.log.info("multiforadb v{s}: opened database '{s}' (compact threshold {d})", .{
        mongo.commands.multifora_version,
        opts.db_path,
        opts.compact_threshold,
    });

    const bootstrap = bootstrap_first_user(init, &opts, node, &engine);

    // **Bound to a network address, everything crosses in clear.** There is no
    // transport encryption in this server (PLAN P1): the supported deployment
    // is a TLS-terminating gateway in front of it, with this process on
    // loopback or a private network. That is the shape TigerBeetle documents
    // for the same reason, and it is only a supported deployment if the person
    // running it knows they are in it -- so a network bind says so once, at the
    // moment the decision is being made, rather than in a document.
    //
    // A warning and not a refusal: a private network behind a gateway is the
    // *recommended* configuration and it needs a network bind. Refusing it
    // would be refusing the thing being recommended.
    if (!is_loopback_bind(opts.bind_ip)) {
        std.log.warn(
            "bound to {s}, and this server has no TLS. Every document and query " ++
                "crosses the wire in clear, and createUser sends the password that way " ++
                "too. Put a TLS-terminating gateway in front and keep this process on a " ++
                "private network or loopback. See SECURITY.md.",
            .{opts.bind_ip},
        );
    }

    // Collected once, from the same iterator `parse_args` read, so what
    // `getCmdLineOpts` reports is what this process was actually given rather
    // than a reconstruction from the parsed options.
    var argv: std.ArrayListUnmanaged([]const u8) = .empty;
    defer argv.deinit(init.gpa);
    {
        var it = std.process.Args.Iterator.init(init.minimal.args);
        defer it.deinit();
        while (it.next()) |a| try argv.append(init.gpa, try init.gpa.dupe(u8, a));
    }
    defer for (argv.items) |a| init.gpa.free(a);

    const cmd_line = mongo.commands.CmdLine{
        .argv = argv.items,
        .bind_ip = opts.bind_ip,
        .port = opts.port,
        .db_path = opts.db_path,
        .auth = opts.auth,
        .repl_set = opts.repl_set,
    };

    var server = mongo.server.Server{
        .gpa = init.gpa,
        .port = opts.port,
        .bind_ip = opts.bind_ip,
        .oid_gen = oid_gen,
        .connection_counter = .init(1),
        .engine = &engine,
        .bootstrap = if (bootstrap) |*b| b else null,
        .start_time = std.Io.Timestamp.now(init.io, .real),
        .ttl_sweep_secs = opts.ttl_sweep_secs,
        .repl_set = opts.repl_set,
        .auth_required = opts.auth,
        .cursor_sweep_secs = opts.cursor_sweep_secs,
        .max_connections = opts.max_connections,
        .handshake_timeout_ms = opts.handshake_timeout_ms,
        .cmd_line = &cmd_line,
        .drain_ms = opts.drain_ms,
        .node = node,
    };
    var failpoints = mongo.failpoint.Registry.init(init.gpa);
    defer failpoints.deinit();
    if (opts.enable_test_commands) {
        std.log.warn("test commands are enabled (configureFailPoint); never use this in production", .{});
        server.failpoints = &failpoints;
        if (node) |n| n.failpoints = &failpoints;
    }
    try server.run();
}

/// `--key-file` makes this process a replica set member; null otherwise.
/// Where `--bootstrap-user` reads its password: never argv, which `ps` and
/// `getCmdLineOpts` show to anyone who can ask.
const bootstrap_password_env = "MULTIFORADB_BOOTSTRAP_PASSWORD";

/// **The first account, without a window.** `--auth` with no users used to let
/// a loopback client create the first account without credentials -- and behind
/// a TLS gateway on the same host, the deployment SECURITY.md recommends, every
/// client is loopback. The wire protocol carries no forwarded-for, so no address
/// can be trusted for this; the operator names the first user instead.
///
/// A standalone server creates that user before it listens. A replica set
/// member cannot -- it has no Engine before `replSetInitiate`, and its users are
/// replicated writes -- so it returns a credential that logs in as root for as
/// long as the set has no users (`commands.Bootstrap`), which is what initiates
/// the set and creates the first real user.
fn bootstrap_first_user(
    init: std.process.Init,
    opts: *const Options,
    node: ?*mongo.repl_node.Node,
    engine: *mongo.db.Engine,
) ?mongo.commands.Bootstrap {
    if (opts.bootstrap_user != null and !opts.auth) {
        bootstrap_refused("--bootstrap-user needs --auth", .{});
    }
    if (!opts.auth) return null;
    const users_exist = if (node) |n|
        n.initialized() and !engine.users.is_empty(init.io)
    else
        !engine.users.is_empty(init.io);
    const name = opts.bootstrap_user orelse {
        if (users_exist) return null;
        // A member that joins a set, or lags it, has no users until they
        // replicate here -- and with no unauthenticated path there is nothing to
        // guard -- so it starts; it only cannot be where the set's first login is.
        if (node != null) {
            std.log.info("no users here yet and no --bootstrap-user: logins wait for " ++
                "users to replicate to this member", .{});
            return null;
        }
        bootstrap_refused("--auth with no users: name the first one with --bootstrap-user " ++
            "NAME and its password in " ++ bootstrap_password_env ++ ", or drop --auth if " ++
            "this database needs no accounts", .{});
    };
    if (users_exist) {
        std.log.info("users exist, so --bootstrap-user '{s}' is not used", .{name});
        return null;
    }
    const password = init.environ_map.get(bootstrap_password_env) orelse "";
    if (password.len == 0) {
        bootstrap_refused("--bootstrap-user needs its password in " ++ bootstrap_password_env, .{});
    }
    if (mongo.commands.password_problem(password)) |why| bootstrap_refused("{s}", .{why});
    if (node != null) {
        const b = mongo.commands.bootstrap_credential(init.io, name, password) catch |err| {
            bootstrap_refused("cannot use --bootstrap-user '{s}': {s}", .{ name, @errorName(err) });
        };
        std.log.info("'{s}' logs in as root on admin until the set has a user " ++
            "(--bootstrap-user)", .{name});
        return b;
    }
    mongo.commands.create_bootstrap_user(engine, init.io, name, password) catch |err| {
        bootstrap_refused("cannot create --bootstrap-user '{s}': {s}", .{ name, @errorName(err) });
    };
    std.log.info("created the first user '{s}' on admin with root (--bootstrap-user)", .{name});
    return null;
}

fn bootstrap_refused(comptime fmt: []const u8, args: anytype) noreturn {
    std.debug.print("multiforadb: refusing to start: " ++ fmt ++ ".\n", args);
    std.process.exit(1);
}

fn open_cluster_member(
    init: std.process.Init,
    opts: *const Options,
    engine: *mongo.db.Engine,
) !?*mongo.repl_node.Node {
    const key_path = opts.key_file orelse return null;
    if (opts.repl_set.len == 0) {
        std.debug.print("multiforadb: --key-file makes a replica set member and needs --repl-set\n", .{});
        std.process.exit(1);
    }
    const key = mongo.repl_meta.load_key(init.io, key_path) catch |err| {
        std.debug.print("multiforadb: cannot use key file '{s}': {s}\n" ++
            "  it must hold 6 to 1024 base64 characters and be readable by its owner only " ++
            "(chmod 600)\n", .{ key_path, @errorName(err) });
        std.process.exit(1);
    };
    const wildcard = std.mem.eql(u8, opts.bind_ip, "0.0.0.0") or std.mem.eql(u8, opts.bind_ip, "::");
    if (opts.repl_host == null and wildcard) {
        std.debug.print("multiforadb: bound to every interface, this member needs --repl-host " ++
            "naming the address its peers and clients reach it at\n", .{});
        std.process.exit(1);
    }
    const me = opts.repl_host orelse
        try std.fmt.allocPrint(init.gpa, "{s}:{d}", .{ opts.bind_ip, opts.port });
    return mongo.repl_node.Node.init(init.gpa, init.io, .{
        .db_path = opts.db_path,
        .set_name = opts.repl_set,
        .key = key,
        .me = me,
        .journal_bytes_max = opts.repl_journal_max,
        .snapshot_policy = opts.snapshot_policy,
        .engine_settings = .{
            .compact_threshold = opts.compact_threshold,
            .cursor_capacity = opts.max_open_cursors,
            .cursor_timeout_ms = opts.cursor_timeout_ms,
            .feed_events = opts.change_stream_events,
            .feed_bytes = opts.change_stream_bytes,
        },
    }, engine) catch |err| open_failed(err, opts.db_path);
}

/// Null means --help: the caller prints usage and exits.
/// Options in the order they are applied: the config file first, the command
/// line over the top.
///
/// **The config file is parsed by the argument parser, not by a second one.**
/// Its lines are the flags exactly as they would be typed, so there is no
/// mapping table between two spellings of the same option and no way for the
/// two to drift -- adding a flag adds a config key for free. `#` starts a
/// comment; tokens are whitespace-separated.
const Tokens = struct {
    items: []const []const u8,
    at: usize = 0,

    fn next(self: *Tokens) ?[]const u8 {
        if (self.at >= self.items.len) return null;
        defer self.at += 1;
        return self.items[self.at];
    }
};

/// Split a config file into flag tokens. Comments run to end of line.
fn tokenize_config(gpa: std.mem.Allocator, text: []const u8, out: *std.ArrayListUnmanaged([]const u8)) !void {
    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |raw| {
        const line = if (std.mem.indexOfScalar(u8, raw, '#')) |h| raw[0..h] else raw;
        var words = std.mem.tokenizeAny(u8, line, " \t\r");
        while (words.next()) |w| try out.append(gpa, w);
    }
}

fn parse_args(init: std.process.Init) !?Options {
    var tokens: std.ArrayListUnmanaged([]const u8) = .empty;
    defer tokens.deinit(init.gpa);

    var argv: std.ArrayListUnmanaged([]const u8) = .empty;
    defer argv.deinit(init.gpa);
    {
        var raw = std.process.Args.Iterator.init(init.minimal.args);
        defer raw.deinit();
        _ = raw.next(); // program name
        while (raw.next()) |a| try argv.append(init.gpa, a);
    }

    // The config file is found by a pre-scan rather than in the main loop,
    // because its contents must come *before* the command line for the command
    // line to win -- and the main loop cannot go back and re-order itself.
    // **Deliberately not freed.** Every option parsed out of this file is a
    // slice *into* it -- `--db`'s path, `--bind`'s address -- so freeing it at
    // the end of this function leaves `Options` pointing at reused memory. The
    // first version did exactly that and the server tried to open a database
    // named by a hundred and forty spaces. It is one small allocation that
    // lives as long as the process, which is precisely the lifetime the things
    // pointing into it have.
    var config_text: ?[]u8 = null;
    for (argv.items, 0..) |a, i| {
        if (!std.mem.eql(u8, a, "--config")) continue;
        if (i + 1 >= argv.items.len) return error.MissingValue;
        const path = argv.items[i + 1];
        config_text = std.Io.Dir.cwd().readFileAlloc(init.io, path, init.gpa, .limited(1 << 20)) catch |err| {
            std.debug.print("multiforadb: cannot read config '{s}': {s}\n", .{ path, @errorName(err) });
            return error.InvalidConfig;
        };
        break;
    }
    if (config_text) |t| try tokenize_config(init.gpa, t, &tokens);
    try tokens.appendSlice(init.gpa, argv.items);

    var o = Options{};
    var it = Tokens{ .items = tokens.items };
    while (it.next()) |arg| {
        // Consumed by the pre-scan above; skipped here so it is not an unknown
        // option, and skipped *with* its value so the value is not either.
        if (std.mem.eql(u8, arg, "--config")) {
            _ = it.next();
            continue;
        }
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
        } else if (std.mem.eql(u8, arg, "--enable-test-commands")) {
            o.enable_test_commands = true;
        } else if (std.mem.eql(u8, arg, "--key-file")) {
            o.key_file = it.next() orelse return error.MissingValue;
        } else if (std.mem.eql(u8, arg, "--repl-host")) {
            o.repl_host = it.next() orelse return error.MissingValue;
        } else if (std.mem.eql(u8, arg, "--repl-journal-max")) {
            const v = it.next() orelse return error.MissingValue;
            o.repl_journal_max = parse_size_suffix(v) orelse {
                std.debug.print("multiforadb: invalid journal bound '{s}'\n", .{v});
                return error.InvalidJournalBound;
            };
            const bound_min = mongo.repl_snapshot_policy.write_reserve_bytes +
                mongo.repl_snapshot_policy.bytes_min;
            if (o.repl_journal_max < bound_min or
                o.repl_journal_max > std.math.maxInt(i64))
            {
                std.debug.print("multiforadb: --repl-journal-max must be {d}..2^63-1 bytes\n", .{
                    bound_min,
                });
                return error.InvalidJournalBound;
            }
        } else if (std.mem.eql(u8, arg, "--bootstrap-user")) {
            o.bootstrap_user = it.next() orelse return error.MissingValue;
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
        } else if (try parse_snapshot_flag(arg, &it, &o)) {
            // The shared CLI/config parser handles snapshot policy too.
        } else if (try parse_cursor_flag(arg, &it, &o)) {
            // Handled: one of the cursor-registry flags.
        } else {
            std.debug.print("multiforadb: unknown option '{s}'\n{s}", .{ arg, usage });
            return error.UnknownOption;
        }
    }
    o.snapshot_policy.validate() catch |err| {
        std.debug.print("multiforadb: invalid replication snapshot policy: {s}\n", .{
            @errorName(err),
        });
        return err;
    };
    return o;
}

fn parse_snapshot_flag(arg: []const u8, it: *Tokens, o: *Options) !bool {
    if (std.mem.eql(u8, arg, "--repl-snapshot-threshold")) {
        const value = it.next() orelse return error.MissingValue;
        o.snapshot_policy.threshold_bytes = parse_size_suffix(value) orelse
            return error.InvalidSnapshotThreshold;
    } else if (std.mem.eql(u8, arg, "--repl-snapshot-max")) {
        const value = it.next() orelse return error.MissingValue;
        o.snapshot_policy.archive_bytes_max = parse_size_suffix(value) orelse
            return error.InvalidSnapshotLimit;
    } else if (std.mem.eql(u8, arg, "--repl-snapshot-idle-ms")) {
        const value = it.next() orelse return error.MissingValue;
        o.snapshot_policy.transfer_idle_ms = std.fmt.parseInt(i64, value, 10) catch
            return error.InvalidSnapshotLease;
    } else if (std.mem.eql(u8, arg, "--repl-snapshot-lifetime-ms")) {
        const value = it.next() orelse return error.MissingValue;
        o.snapshot_policy.transfer_life_ms = std.fmt.parseInt(i64, value, 10) catch
            return error.InvalidSnapshotLease;
    } else return false;
    return true;
}

/// The cursor-registry flags, grouped so `parse_args` stays one flat table of
/// options. Returns whether `arg` was one of them; consumes its value if so.
fn parse_cursor_flag(arg: []const u8, it: *Tokens, o: *Options) !bool {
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
    } else if (std.mem.eql(u8, arg, "--max-connections")) {
        const v = it.next() orelse return error.MissingValue;
        o.max_connections = std.fmt.parseInt(u32, v, 10) catch 0;
        // Zero is refused rather than read as "no limit". A server told to
        // serve nobody is a typo every time, and "0 means unlimited" is the
        // convention that puts an unbounded server one keystroke away.
        if (o.max_connections == 0) {
            std.debug.print("multiforadb: invalid max connections '{s}'\n", .{v});
            return error.InvalidMaxConnections;
        }
    } else if (std.mem.eql(u8, arg, "--drain-ms")) {
        const v = it.next() orelse return error.MissingValue;
        o.drain_ms = std.fmt.parseInt(i64, v, 10) catch -1;
        // Zero is legal: "do not wait, checkpoint and go".
        if (o.drain_ms < 0) {
            std.debug.print("multiforadb: invalid drain timeout '{s}'\n", .{v});
            return error.InvalidDrainTimeout;
        }
    } else if (std.mem.eql(u8, arg, "--log-level")) {
        const v = it.next() orelse return error.MissingValue;
        o.log_level = mongo.log.parse_level(v) orelse {
            std.debug.print("multiforadb: invalid log level '{s}'\n", .{v});
            return error.InvalidLogLevel;
        };
    } else if (std.mem.eql(u8, arg, "--log-file")) {
        o.log_file = it.next() orelse return error.MissingValue;
    } else if (std.mem.eql(u8, arg, "--handshake-timeout-ms")) {
        const v = it.next() orelse return error.MissingValue;
        // Zero *is* meaningful here, unlike --max-connections: it turns the
        // reaper off, which is what a test harness pausing under a debugger
        // wants and what nothing else should.
        o.handshake_timeout_ms = std.fmt.parseInt(i64, v, 10) catch -1;
        if (o.handshake_timeout_ms < 0) {
            std.debug.print("multiforadb: invalid handshake timeout '{s}'\n", .{v});
            return error.InvalidHandshakeTimeout;
        }
    } else {
        return false;
    }
    return true;
}
