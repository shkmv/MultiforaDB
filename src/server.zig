//! TCP server speaking the MongoDB wire protocol. Accept loop dispatches each
//! connection onto the Io worker pool; a connection is handled until the peer
//! closes it or a protocol error occurs.

const std = @import("std");
const bson = @import("bson.zig");
const wire = @import("wire.zig");
const commands = @import("commands.zig");
const db = @import("db.zig");
const repl_node = @import("repl_node.zig");
const failpoint = @import("failpoint.zig");

/// Default connection limit. mongod's `maxIncomingConnections` default is 65536,
/// but mongod does not spend a thread per connection. This server does, so the
/// default is lower. `--max-connections` raises it to mongod's when needed.
pub const default_max_connections: u32 = 1024;

/// How long a connection may stay silent before it is closed, in milliseconds.
///
/// This times the handshake, not the connection. Drivers keep pools of idle
/// authenticated sockets open for minutes, so a general idle timeout would break
/// ordinary clients. The timeout targets a peer that connects and never sends a
/// first message: it holds a thread and a slot. The clock stops when the first
/// complete message arrives and does not restart.
pub const default_handshake_timeout_ms: i64 = 30_000;

/// One accepted connection, as the reaper sees it. The array is sized once at
/// startup and never grows (`docs/TIGER_STYLE.md`).
const Conn = struct {
    /// The occupying connection's id, or 0 when the slot is free. Only the
    /// accept loop stores a non-zero id (see `claim_slot`).
    id: std.atomic.Value(u32) = .init(0),
    /// The socket, so the reaper can shut it down. Only meaningful while `id`
    /// is non-zero.
    handle: std.posix.fd_t = -1,
    /// When the connection was accepted. Written before `id` is published and
    /// read only while `id` is non-zero, so it needs no atomicity of its own.
    accepted_ms: i64 = 0,
    /// Set once a complete message has been read from this peer. The reaper
    /// then ignores the connection.
    spoke: std.atomic.Value(bool) = .init(false),
};

/// Set by the signal handler, read by `shutdown_monitor`.
///
/// A file-scope atomic, not a field: a signal handler runs on any thread with
/// no context, so it has no `*Server`. The handler only does this store. It
/// must not allocate, lock or log, so the shutdown work runs on a fiber that
/// polls this flag.
var shutdown_requested: std.atomic.Value(bool) = .init(false);

fn on_shutdown_signal(_: std.posix.SIG) callconv(.c) void {
    shutdown_requested.store(true, .monotonic);
}

/// How long a shutdown waits for connections to finish before going anyway.
///
/// Bounded because `systemd`'s `TimeoutStopSec` is bounded. A shutdown that
/// waits forever for one stuck client gets `SIGKILL`ed, and then no checkpoint
/// runs. Stopping after a bounded wait is better than being killed at an
/// arbitrary point.
pub const default_drain_ms: i64 = 10_000;

pub const Server = struct {
    gpa: std.mem.Allocator,
    port: u16,
    bind_ip: []const u8,
    oid_gen: bson.ObjectIdGen,
    /// Every connection ever accepted. Monotonic, never decremented. It is
    /// `totalCreated`, and it names a connection in log lines.
    connection_counter: std.atomic.Value(u32),
    /// Connections open now. Incremented in the accept loop before a handler
    /// is spawned and decremented by that handler's `defer`, so the admitted
    /// count never exceeds `max_connections`, even briefly.
    ///
    /// `serverStatus` used to report `connection_counter` as
    /// `connections.current`. That number only rises, so leak monitors saw a
    /// leak on every healthy server. This counter fixes that.
    live_connections: std.atomic.Value(u32) = .init(0),
    engine: *db.Engine,
    start_time: std.Io.Timestamp,
    /// Seconds between TTL sweeps; 0 leaves the monitor unspawned. Signed
    /// because std.Io.Duration.fromSeconds takes i64. The CLI rejects
    /// negatives.
    ttl_sweep_secs: i64,
    /// Seconds between idle-cursor sweeps; 0 leaves that monitor unspawned.
    /// mongod's own `clientCursorMonitorFrequencySecs` default is 4.
    cursor_sweep_secs: i64,
    /// The replica set this server advertises membership of; empty makes it a
    /// standalone. This changes driver behaviour: a driver that sees a
    /// `setName` attaches a transaction number to every write.
    repl_set: []const u8 = "",
    /// Whether a connection must authenticate before it may do anything but
    /// `ping`, `hello` and `isMaster`. Off by default, so existing gates run
    /// unchanged and auth is tested on its own.
    auth_required: bool = false,
    /// `hosts`/`me`/`primary`, built once from the bound address by `run`.
    advertised: []const u8 = "",
    /// The most connections served at once. Past it a connection is accepted
    /// and closed at once, as mongod does at `maxIncomingConnections`. The
    /// client has sent nothing yet, so there is nothing to reply to.
    ///
    /// `docs/TIGER_STYLE.md` requires a limit ("put a limit on everything").
    /// Without one, each connection costs a thread and its buffers, and an
    /// unauthenticated peer could open them until the process dies.
    max_connections: u32 = default_max_connections,
    /// How this process was started, for `getCmdLineOpts`. Null makes that
    /// command report an empty command line, as the unit tests and the
    /// in-process front-ends expect.
    cmd_line: ?*const commands.CmdLine = null,
    /// Milliseconds a connection may stay silent before the reaper closes it;
    /// 0 disables the reaper entirely.
    handshake_timeout_ms: i64 = default_handshake_timeout_ms,
    /// One slot per admissible connection, allocated by `run`. Empty until
    /// then, and always empty for the in-process front-ends and unit tests.
    conns: []Conn = &.{},
    /// Milliseconds a shutdown waits for live connections to drain; 0 goes
    /// straight to the checkpoint.
    drain_ms: i64 = default_drain_ms,
    /// A replica set member (`--key-file`). Its Engine may be absent (not yet
    /// initialized) or replaced (rollback), so everything that touches it
    /// holds the member's engine lock.
    node: ?*repl_node.Node = null,
    /// `--enable-test-commands`: the process's fail points.
    failpoints: ?*failpoint.Registry = null,
    /// A replica set member's `--bootstrap-user` (`commands.Bootstrap`).
    bootstrap: ?*const commands.Bootstrap = null,

    pub fn run(self: *Server) !void {
        // Unbounded async limit: connection handlers otherwise fall back to
        // running inline on the accept-loop fiber once busy_count hits the
        // default cpu_count-1, which blocks accept() for the handler's
        // lifetime and stalls new connections (handshake timeouts). With an
        // unlimited limit the pool spawns a thread per live connection.
        var threaded: std.Io.Threaded = std.Io.Threaded.init(self.gpa, .{ .async_limit = .unlimited });
        defer threaded.deinit();
        // Without a signal handler, `systemctl stop` was an abrupt stop.
        // Recovery handled it (the log is a WAL and the crash suites test it),
        // but every restart paid a full replay instead of a checkpoint.
        install_shutdown_handlers();
        return self.serve(threaded.io(), true);
    }

    /// Everything `run` does on a given Io: what the cluster simulator calls,
    /// with its own Io and no process signals to watch.
    pub fn serve(self: *Server, io: std.Io, watch_shutdown: bool) !void {
        var addr = try std.Io.net.IpAddress.parse(self.bind_ip, self.port);
        var listener = try addr.listen(io, .{ .reuse_address = true });
        defer listener.deinit(io);

        std.log.info("listening on {s}:{d}", .{ self.bind_ip, self.port });
        // The advertised address must be the one the client connected to.
        // Otherwise a driver discovers the server again under another name and
        // monitors both.
        const advertised = if (self.node) |n|
            try self.gpa.dupe(u8, n.options.me)
        else
            try std.fmt.allocPrint(self.gpa, "{s}:{d}", .{ self.bind_ip, self.port });
        defer self.gpa.free(advertised);
        self.advertised = advertised;
        if (self.repl_set.len > 0) {
            std.log.info("advertising replica set '{s}' as {s}", .{
                self.repl_set,
                advertised,
            });
        }

        // One slot per admissible connection, so a successful claim on the
        // counter always finds a slot.
        const conns = try self.gpa.alloc(Conn, self.max_connections);
        defer self.gpa.free(conns);
        for (conns) |*c| c.* = .{};
        self.conns = conns;
        defer self.conns = &.{};

        var group: std.Io.Group = .init;
        defer group.cancel(io);

        // The TTL monitor is a member of the connection group, so the
        // `group.cancel` above stops it with everything else.
        if (self.ttl_sweep_secs > 0) group.async(io, ttl_monitor, .{ io, self });
        // A separate fiber, not a branch in ttl_monitor: the cadences differ
        // by more than 10x (4 s against 60 s), and a failed TTL sweep must not
        // stop cursor reclaim. It also runs when TTL sweeping is disabled, the
        // configuration the spec runner uses.
        if (self.cursor_sweep_secs > 0) group.async(io, cursor_monitor, .{ io, self });
        // A third monitor for the same reasons: an unrelated sweep failing must
        // not stop this one, and the cadences are independent.
        if (self.handshake_timeout_ms > 0) group.async(io, handshake_monitor, .{ io, self });
        if (watch_shutdown) group.async(io, shutdown_monitor, .{ io, self });
        if (self.node) |n| try n.start(&group, io);

        while (true) {
            const stream = listener.accept(io) catch |err| switch (err) {
                error.Canceled => return,
                else => {
                    std.log.warn("accept error: {s}", .{@errorName(err)});
                    continue;
                },
            };
            // Claim the slot here, not in the handler. Checking here and
            // incrementing in the handler would admit every connection that
            // raced between the two, which is the burst the limit is for.
            // Claim first, and release it if the claim went over the limit.
            const live = self.live_connections.fetchAdd(1, .monotonic) + 1;
            if (live > self.max_connections) {
                _ = self.live_connections.fetchSub(1, .monotonic);
                // Closed without a reply, as mongod does past
                // `maxIncomingConnections`. The peer has sent no request, and
                // reading one would spend the resource the limit protects.
                stream.close(io);
                std.log.warn("refused a connection: at the limit of {d}", .{
                    self.max_connections,
                });
                continue;
            }
            // The counter has room, so a free slot exists: both are sized
            // `max_connections` and both are released together.
            const now_ms = std.Io.Timestamp.now(io, .real).toMilliseconds();
            const slot = self.claim_slot(stream, now_ms) orelse {
                _ = self.live_connections.fetchSub(1, .monotonic);
                stream.close(io);
                std.log.warn("refused a connection: no free slot", .{});
                continue;
            };
            group.async(io, handle_connection, .{ io, stream, self, slot });
        }
    }

    /// Take a free slot for `stream`, or null if every one is taken.
    ///
    /// `accepted_ms` and `handle` are written *before* `id` is published,
    /// because `id` is what makes the reaper look at the rest of the slot.
    fn claim_slot(self: *Server, stream: std.Io.net.Stream, now_ms: i64) ?u32 {
        for (self.conns, 0..) |*c, i| {
            // No compare-exchange needed: the accept loop, one fiber, is the
            // only writer of a non-zero id. The only concurrent write is a
            // departing handler storing 0, which frees a slot but never takes
            // one. A plain load-then-store cannot lose a race.
            if (c.id.load(.acquire) != 0) continue;
            c.handle = stream.socket.handle;
            c.accepted_ms = now_ms;
            c.spoke.store(false, .monotonic);
            // Published last: a non-zero `id` tells the reaper the slot is
            // valid, so every field it reads must already be written.
            c.id.store(self.connection_counter.fetchAdd(1, .monotonic), .release);
            return @intCast(i);
        }
        // Unreachable while the counter and the slots agree. A refusal, not
        // an assert: an accounting bug should cost one connection, not abort
        // the database.
        return null;
    }

    fn release_slot(self: *Server, slot: u32) void {
        self.conns[slot].id.store(0, .release);
    }
};

/// Expire documents under TTL indexes every `ttl_sweep_secs` seconds, until
/// the group is canceled. The sweep takes the catalog lock and one
/// collection's write lock at a time, like a write command. A sweep failure is
/// logged, not fatal; the next sweep retries.
fn ttl_monitor(io: std.Io, server: *Server) error{Canceled}!void {
    const interval: std.Io.Duration = .fromSeconds(server.ttl_sweep_secs);
    while (true) {
        // Sleep first: at startup the engine has just replayed the log, and an
        // immediate sweep would compete with the first connections for the
        // collection locks.
        try std.Io.sleep(io, interval, .awake);
        const now_ms = std.Io.Timestamp.now(io, .real).toMilliseconds();
        if (server.node) |node| {
            cluster_ttl_sweep(node, now_ms);
            continue;
        }
        _ = server.engine.ttl_sweep(now_ms) catch |err| {
            std.log.warn("TTL sweep failed: {s}", .{@errorName(err)});
            continue;
        };
        if (server.engine.take_checkpoint()) {
            server.engine.checkpoint() catch |err| {
                std.log.warn("checkpoint failed: {s}", .{@errorName(err)});
                server.engine.checkpoint_pending.store(true, .release);
            };
        }
        if (server.engine.take_compact()) {
            server.engine.compact() catch |err| {
                std.log.warn("compaction failed: {s}", .{@errorName(err)});
            };
        }
    }
}

/// A member expires documents only as the primary, and journals the deletions
/// like any other write so every member removes the same documents. A
/// secondary's own clock never decides an expiry.
fn cluster_ttl_sweep(node: *repl_node.Node, now_ms: i64) void {
    node.enter() catch return;
    defer node.leave();
    if (!node.is_writable()) return;
    node.begin_write() catch return;
    _ = node.engine.ttl_sweep(now_ms) catch |err| {
        std.log.warn("TTL sweep failed: {s}", .{@errorName(err)});
    };
    _ = node.end_write() catch |err| {
        std.log.warn("TTL deletions could not be journaled: {s}", .{@errorName(err)});
        return;
    };
    if (node.engine.take_checkpoint()) {
        node.engine.checkpoint() catch |err| {
            std.log.warn("checkpoint failed: {s}", .{@errorName(err)});
            node.engine.checkpoint_pending.store(true, .release);
        };
    }
}

/// Reap idle state until the group is canceled: unused cursors, uncommitted
/// transactions and unused sessions. Takes no engine lock; every registry it
/// touches has its own leaf mutex.
fn cursor_monitor(io: std.Io, server: *Server) error{Canceled}!void {
    const interval: std.Io.Duration = .fromSeconds(server.cursor_sweep_secs);
    while (true) {
        // Sleep first: at startup there is nothing to reap and the listener
        // needs the CPU.
        try std.Io.sleep(io, interval, .awake);
        const now_ms = std.Io.Timestamp.now(io, .real).toMilliseconds();
        if (server.node) |node| node.enter() catch continue;
        defer if (server.node) |node| node.leave();
        _ = server.engine.cursors.sweep(io, now_ms);
        // The session table uses the same tick instead of a fourth fiber. Both
        // are leaf-locked registries, neither takes an engine lock, and the
        // cursor cadence (4 s) is finer than either timeout needs.
        //
        // `sweep` existed since M4.5 but ran only in its own tests until this
        // call, so the session table grew until the process ended.
        // `abort_expired_transactions` matters sooner: an open transaction pins
        // a slab snapshot, so an abandoned one holds disk space until aborted.
        _ = server.engine.sessions.abort_expired_transactions(io, now_ms);
        // A member may locally expire only never-journaled intents. IDs with
        // canonical history stay until the leader's ordered retirement.
        _ = server.engine.sessions.sweep(io, now_ms);
        if (server.node) |node| {
            _ = node.reap_sessions(now_ms) catch |err| {
                if (err != error.NotWritablePrimary) {
                    std.log.warn("session retirement deferred: {s}", .{@errorName(err)});
                }
                continue;
            };
        }
    }
}

/// Install handlers for SIGTERM and SIGINT.
///
/// `std.Io.Threaded` installs its own handlers for `SIGIO` (used for
/// cancellation) and `SIGPIPE`, but not for these two. There is nothing to
/// chain to, so the previous disposition is not saved.
fn install_shutdown_handlers() void {
    if (std.posix.Sigaction == void) return;
    const act: std.posix.Sigaction = .{
        .handler = .{ .handler = on_shutdown_signal },
        .mask = std.posix.sigemptyset(),
        .flags = 0,
    };
    std.posix.sigaction(.TERM, &act, null);
    std.posix.sigaction(.INT, &act, null);
}

/// Notice a shutdown signal, drain, checkpoint, and exit.
///
/// A polling fiber does the work, not the signal handler. A handler may not
/// allocate, lock or log, and a checkpoint does all three. A handler also
/// cannot unwind `run`: the accept loop is blocked in `accept(2)` and the
/// connection handlers in `read(2)`. The handler only sets a flag.
///
/// It interrupts nothing. An in-flight command is waited for, and abandoned
/// past the drain deadline. This is safe because an acknowledged write is
/// fsynced before its reply. The checkpoint only shortens the replay on the
/// next start; it adds no durability. A client mid-request sees its connection
/// close.
fn shutdown_monitor(io: std.Io, server: *Server) error{Canceled}!void {
    const tick: std.Io.Duration = .fromMilliseconds(100);
    while (!shutdown_requested.load(.monotonic)) {
        try std.Io.sleep(io, tick, .awake);
    }

    // Drains operations, not connections. The first version waited for
    // `live_connections` to reach zero. That never happens with a normal
    // client, because drivers keep pools of idle sockets open, so the drain
    // always ran to its deadline. `e2e6.js` caught it: its `stopServer` waits
    // five seconds and the default drain is ten, so the next phase opened the
    // database files while the old process still held them.
    //
    // An operation can be half-done; an idle connection cannot. Closing an
    // idle connection costs the client a reconnect, as any restart does.
    // A member with no Engine has nothing to drain or checkpoint.
    if (server.node) |node| node.enter() catch {
        std.log.info("shutdown complete", .{});
        std.process.exit(0);
    };
    const in_flight = server.engine.ops.live_count(io);
    std.log.info("shutdown signal received; draining {d} operation(s)", .{in_flight});

    const started = std.Io.Timestamp.now(io, .real).toMilliseconds();
    while (server.engine.ops.live_count(io) > 0) {
        const waited = std.Io.Timestamp.now(io, .real).toMilliseconds() -| started;
        if (waited >= server.drain_ms) {
            std.log.warn("drain deadline reached with {d} operation(s) still running", .{
                server.engine.ops.live_count(io),
            });
            break;
        }
        std.Io.sleep(io, tick, .awake) catch break;
    }

    // The next start replays from this checkpoint instead of the last one the
    // write path armed.
    server.engine.checkpoint() catch |err| {
        std.log.warn("shutdown checkpoint failed: {s}", .{@errorName(err)});
    };
    std.log.info("shutdown complete", .{});

    // `exit` instead of unwinding: `run`'s accept loop is in `accept(2)` and
    // `group.cancel` is a blocking join over handlers blocked in `read(2)`, so
    // returning would hang. Everything that must be durable already is.
    std.process.exit(0);
}

/// Close connections that were accepted and never sent a message.
///
/// This times the handshake only; `default_handshake_timeout_ms` explains why
/// a general idle timeout would be a bug. A peer past its budget gets
/// `shutdown(2)`. Its handler's blocked read then returns, and the handler
/// unwinds and releases its own slot. The reaper never closes the socket or
/// frees the slot itself, for the same reason `cursor.Store.kill` never frees a
/// pinned cursor.
fn handshake_monitor(io: std.Io, server: *Server) error{Canceled}!void {
    // A quarter of the budget, so a connection is closed within 25% past its
    // deadline instead of up to a whole budget past it.
    const every_ms: i64 = @max(1000, @divTrunc(server.handshake_timeout_ms, 4));
    const interval: std.Io.Duration = .fromMilliseconds(every_ms);
    while (true) {
        try std.Io.sleep(io, interval, .awake);
        const now_ms = std.Io.Timestamp.now(io, .real).toMilliseconds();
        for (server.conns) |*c| {
            if (c.id.load(.acquire) == 0) continue;
            if (c.spoke.load(.monotonic)) continue;
            if (now_ms -| c.accepted_ms < server.handshake_timeout_ms) continue;
            // Best effort: if the handler is already unwinding, the fd is
            // closed and this returns EBADF. The connection is gone either way,
            // so the error is ignored.
            //
            // The system layer selects Linux syscalls for the static server
            // and libc for hosts that link it. There is no std.Io shutdown.
            _ = std.posix.system.shutdown(c.handle, std.posix.SHUT.RDWR);
            std.log.info("closed conn {d}: silent for {d} ms", .{
                c.id.load(.monotonic),
                server.handshake_timeout_ms,
            });
        }
    }
}

/// The address of the peer on the other end of `stream`.
///
/// Uses `std.posix` against the house style, as `pager.zig` does, because
/// `std.Io` has no way to ask. `std.Io.net.Server.accept` returns a bare
/// `Stream` with no peer address, so the only option is `getpeername(2)` on the
/// handle. It is one non-blocking call on an accepted socket, with no I/O.
///
/// The address used to be hardcoded to `"127.0.0.1:0"`. `whatsmyuri` then
/// returned a fixed string to every client, and the loopback half of the
/// first-user exception in `commands.dispatch` could not be implemented,
/// because the dispatch had no real address to test.
///
/// A failure is not fatal and is not treated as loopback: an unidentified peer
/// does not get local privileges. The connection still works but cannot create
/// the first user.
fn peer_of(stream: std.Io.net.Stream, buf: []u8) struct { desc: []const u8, loopback: bool } {
    // A simulated socket is no descriptor, and getpeername on one is
    // `unreachable` in std.posix.
    if (@hasDecl(@import("root"), "multifora_simulated_io")) return .{ .desc = "sim", .loopback = true };
    var addr: std.posix.sockaddr.storage = undefined;
    var len: std.posix.socklen_t = @sizeOf(@TypeOf(addr));
    std.posix.getpeername(stream.socket.handle, @ptrCast(&addr), &len) catch {
        return .{ .desc = "unknown", .loopback = false };
    };

    switch (addr.family) {
        std.posix.AF.INET => {
            const in: *const std.posix.sockaddr.in = @ptrCast(@alignCast(&addr));
            const octets: [4]u8 = @bitCast(in.addr);
            const port = std.mem.bigToNative(u16, in.port);
            const desc = std.fmt.bufPrint(buf, "{d}.{d}.{d}.{d}:{d}", .{
                octets[0], octets[1], octets[2], octets[3], port,
            }) catch "unknown";
            // All of 127.0.0.0/8, which the kernel treats as loopback, not
            // only 127.0.0.1.
            return .{ .desc = desc, .loopback = octets[0] == 127 };
        },
        std.posix.AF.INET6 => {
            const in6: *const std.posix.sockaddr.in6 = @ptrCast(@alignCast(&addr));
            const port = std.mem.bigToNative(u16, in6.port);
            const b = in6.addr;
            // Eight groups, longhand. Not the RFC 5952 canonical form (no `::`
            // elision, no v4-mapped dotted tail): the string is for people
            // reading a log line or `whatsmyuri`, and the long form is easier
            // to read unambiguously. Nothing parses it back.
            var w: usize = 0;
            const desc = blk: {
                buf[w] = '[';
                w += 1;
                for (0..8) |g| {
                    const part = std.mem.readInt(u16, b[g * 2 ..][0..2], .big);
                    const s = std.fmt.bufPrint(buf[w..], "{s}{x}", .{
                        if (g == 0) "" else ":", part,
                    }) catch break :blk "unknown";
                    w += s.len;
                }
                const tail = std.fmt.bufPrint(buf[w..], "]:{d}", .{port}) catch
                    break :blk "unknown";
                break :blk buf[0 .. w + tail.len];
            };
            // `::1` and the v4-mapped `::ffff:127.0.0.0/8`. A v4 client on a
            // dual-stack listener arrives in the v4-mapped form, so testing
            // only `::1` would deny the exception to a local client.
            const is_v6_loopback = std.mem.eql(u8, &b, &@as([15]u8, @splat(0)) ++ [_]u8{1});
            const is_v4_mapped_loopback = std.mem.eql(u8, b[0..12], &@as([10]u8, @splat(0)) ++
                [_]u8{ 0xff, 0xff }) and b[12] == 127;
            return .{ .desc = desc, .loopback = is_v6_loopback or is_v4_mapped_loopback };
        },
        // A unix socket has no address to print and is always local.
        std.posix.AF.UNIX => return .{ .desc = "unix", .loopback = true },
        else => return .{ .desc = "unknown", .loopback = false },
    }
}

/// Entry point required by `Group.async`: must return only `error.Canceled`.
fn handle_connection(
    io: std.Io,
    stream: std.Io.net.Stream,
    server: *Server,
    slot: u32,
) error{Canceled}!void {
    // The accept loop claimed the slot, so it is released here on every path,
    // including the `catch {}` below that swallows the connection's error. A
    // `defer` in `handle_connection_inner` would also work; releasing here
    // keeps the pairing with the accept loop's `fetchAdd` in one place.
    defer _ = server.live_connections.fetchSub(1, .monotonic);
    defer server.release_slot(slot);
    handle_connection_inner(io, stream, server, slot) catch {};
}

fn handle_connection_inner(
    io: std.Io,
    stream: std.Io.net.Stream,
    server: *Server,
    slot: u32,
) !void {
    defer stream.close(io);

    // Assigned by `claim_slot` and stored in the slot, not taken here: two
    // `fetchAdd`s on one counter would number every connection twice.
    const connection_id = server.conns[slot].id.load(.monotonic);
    // Lives for the whole connection: `ctx.client_desc` borrows it.
    var peer_buf: [64]u8 = undefined;
    const peer = peer_of(stream, &peer_buf);
    var read_scratch: [16 * 1024]u8 = undefined;
    var write_scratch: [16 * 1024]u8 = undefined;
    var reader = stream.reader(io, &read_scratch);
    var writer = stream.writer(io, &write_scratch);

    var msg_buf: std.ArrayListUnmanaged(u8) = .empty;
    defer msg_buf.deinit(server.gpa);
    var out_buf: std.ArrayListUnmanaged(u8) = .empty;
    defer out_buf.deinit(server.gpa);

    var reply_request_id: u32 = 1;
    // One reply for the whole connection, reset per request: its arena
    // keeps its pages instead of being rebuilt for every command.
    var reply = wire.Reply.init(server.gpa);
    defer reply.deinit();
    var ctx = commands.Context{
        .gpa = server.gpa,
        .io = io,
        .oid_gen = &server.oid_gen,
        .connection_id = connection_id,
        .client_desc = peer.desc,
        .client_is_loopback = peer.loopback,
        .connections = &server.live_connections,
        .cmd_line = server.cmd_line,
        .max_connections = server.max_connections,
        .engine = server.engine,
        .server_start = server.start_time,
        .repl_set = if (server.repl_set.len > 0) server.repl_set else null,
        .auth_required = server.auth_required,
        .me = server.advertised,
        .node = server.node,
        .failpoints = server.failpoints,
        .bootstrap = server.bootstrap,
    };

    while (true) {
        // A pooled connection lives for hours. Without trimming, one bulk
        // insert or large batch kept its peak buffers (up to 48 MiB each way)
        // for the connection's lifetime.
        trim_buffer(server.gpa, &msg_buf);
        trim_buffer(server.gpa, &out_buf);
        var len_bytes: [4]u8 = undefined;
        reader.interface.readSliceAll(&len_bytes) catch return; // client disconnected (EOF or RST)
        const total: u32 = std.mem.readInt(u32, &len_bytes, .little);
        if (total < 16 or total > wire.max_message_size) {
            std.log.debug("bad message length {d} on conn {d}", .{
                total,
                connection_id,
            });
            return;
        }

        msg_buf.clearRetainingCapacity();
        try msg_buf.ensureTotalCapacity(server.gpa, total);
        msg_buf.items.len = total;
        std.mem.writeInt(u32, msg_buf.items[0..4], total, .little);
        reader.interface.readSliceAll(msg_buf.items[4..]) catch |err| {
            std.log.debug("read error on conn {d}: {s} (body, len {d})", .{
                connection_id,
                @errorName(err),
                total,
            });
            return;
        };

        // A complete message has arrived, so the handshake reaper ignores this
        // peer from now on. Set after the body read, not after the length: a
        // peer that sends four bytes and then nothing is the case the reaper
        // targets.
        server.conns[slot].spoke.store(true, .monotonic);

        // OP_COMPRESSED is unwrapped here and nowhere else. Everything after
        // this sees an ordinary OP_MSG: compression belongs to the transport,
        // and the dispatch does not need to handle it.
        var unwrapped: ?[]u8 = null;
        defer if (unwrapped) |u| server.gpa.free(u);
        const request = blk: {
            if (msg_buf.items.len < 16) break :blk msg_buf.items;
            const op: i32 = std.mem.readInt(i32, msg_buf.items[12..16], .little);
            if (op != wire.op_code_compressed) break :blk msg_buf.items;
            const plain = wire.decompress(server.gpa, msg_buf.items) catch |err| {
                std.log.debug("undecompressable request on conn {d}: {s}", .{
                    connection_id, @errorName(err),
                });
                return;
            };
            unwrapped = plain;
            break :blk plain;
        };

        // Borrowed: `msg_buf` and `unwrapped` are held until `msg.deinit`.
        var msg = wire.Message.parse_borrowed(server.gpa, request) catch |err| {
            const op: i32 = if (request.len >= 16) std.mem.readInt(i32, request[12..16], .little) else 0;
            // An unparseable body gets an error reply when the 16-byte header
            // parsed, because the reply can name the `requestID`. This used to
            // close the socket, and the client could not tell "document too
            // deeply nested" from "server died".
            //
            // A message too short to hold a header still closes the socket:
            // there is no `requestID` to reply to.
            if (request.len >= 16 and op == wire.op_code_msg) {
                const request_id: u32 = std.mem.readInt(u32, request[4..8], .little);
                out_buf.clearRetainingCapacity();
                const body = [_]bson.Pair{
                    .{ .key = "ok", .value = .{ .double = 0 } },
                    .{ .key = "errmsg", .value = .{ .string = wire.parse_error_text(err) } },
                    .{ .key = "code", .value = .{ .int32 = wire.parse_error_code(err) } },
                    .{ .key = "codeName", .value = .{ .string = wire.parse_error_name(err) } },
                };
                wire.write_message(server.gpa, reply_request_id, request_id, 0, &body, &out_buf) catch return;
                reply_request_id +%= 1;
                writer.interface.writeAll(out_buf.items) catch return;
                writer.interface.flush() catch return;
                continue;
            }
            std.log.debug("bad message on conn {d}: {s} (opCode {d})", .{
                connection_id,
                @errorName(err),
                op,
            });
            return;
        };
        defer msg.deinit();

        reply.reset();

        // `commands.execute` owns the envelope (dispatch, partial-reply discard,
        // write-concern and cluster-time fields), so this front-end and the
        // wasm one answer every command the same way. Only the logging is
        // here, because it names the connection.
        if (commands.execute(&ctx, &msg, &reply)) |err| {
            std.log.debug("dispatch error on conn {d} cmd {s}: {s}", .{
                connection_id,
                msg.command_name(),
                @errorName(err),
            });
        }

        // `failCommand` with `closeConnection`: no reply, the socket goes.
        if (ctx.close_connection) return;
        // False means the request set `moreToCome` and there is nothing to send;
        // see `wire.finish` for why answering anyway desyncs the connection.
        const sending = wire.finish(
            server.gpa,
            &msg,
            &reply,
            reply_request_id,
            &out_buf,
        ) catch |err| {
            std.log.debug("reply build error on conn {d}: {s}", .{
                connection_id,
                @errorName(err),
            });
            return;
        };
        if (!sending) continue;
        reply_request_id +%= 1;
        // Compressed only if the handshake negotiated it, and only the reply;
        // the request's framing is the client's choice. If compression fails,
        // the message is sent plain: the opcode tells the client which it got.
        var compressed: ?[]u8 = null;
        defer if (compressed) |c| server.gpa.free(c);
        const to_send = blk: {
            const codec = ctx.compressor orelse break :blk out_buf.items;
            const wrapped = wire.compress(server.gpa, out_buf.items, codec) catch break :blk out_buf.items;
            compressed = wrapped;
            break :blk wrapped;
        };
        writer.interface.writeAll(to_send) catch |err| {
            std.log.debug("write error on conn {d}: {s}", .{
                connection_id,
                @errorName(err),
            });
            return;
        };
        writer.interface.flush() catch |err| {
            std.log.debug("flush error on conn {d}: {s}", .{
                connection_id,
                @errorName(err),
            });
            return;
        };
    }
}

/// What a connection keeps between requests: the common size, not the peak.
pub const retained_buffer_bytes = 1 << 20;

fn trim_buffer(gpa: std.mem.Allocator, buf: *std.ArrayListUnmanaged(u8)) void {
    if (buf.capacity > retained_buffer_bytes) buf.clearAndFree(gpa);
}
