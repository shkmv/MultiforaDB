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

/// Default connection ceiling. mongod's own `maxIncomingConnections` default is
/// 65536, which is a number chosen for a server that does not spend a thread per
/// connection; this one does, so the default is the one a laptop survives and
/// `--max-connections` is there for anyone who needs mongod's.
pub const default_max_connections: u32 = 1024;

/// How long a connection may stay silent before it is closed, in milliseconds.
///
/// **This times the handshake, not the connection.** A general idle timeout
/// would be wrong: every MongoDB driver keeps a pool of authenticated sockets
/// open and idle for minutes, and reaping those would break ordinary clients to
/// stop a hypothetical one. What is not legitimate is a peer that connects and
/// never sends a first message -- it costs a thread and a slot and has proved
/// nothing. So the clock stops the moment a complete message arrives, and never
/// starts again.
pub const default_handshake_timeout_ms: i64 = 30_000;

/// One accepted connection, as the reaper sees it. The array of these is sized
/// once at startup and never grows -- `docs/TIGER_STYLE.md` again.
const Conn = struct {
    /// The occupying connection's id, or 0 when the slot is free. Claimed with
    /// a compare-exchange, so two accept loops could not take the same slot
    /// even though only one ever runs.
    id: std.atomic.Value(u32) = .init(0),
    /// The socket, so the reaper can shut it down. Only meaningful while `id`
    /// is non-zero.
    handle: std.posix.fd_t = -1,
    /// When the connection was accepted. Written before `id` is published and
    /// read only while `id` is non-zero, so it needs no atomicity of its own.
    accepted_ms: i64 = 0,
    /// Set once a complete message has been read from this peer. After that
    /// the reaper leaves it alone forever.
    spoke: std.atomic.Value(bool) = .init(false),
};

/// Set by the signal handler, read by `shutdown_monitor`.
///
/// A file-scope atomic rather than a field, because a signal handler runs on
/// whatever thread the kernel picks with no argument and no context -- there is
/// nowhere to put a `*Server`. Everything the handler does is this one store:
/// it is not allowed to allocate, lock, log or call anything that might, so the
/// work happens on an ordinary fiber that polls it.
var shutdown_requested: std.atomic.Value(bool) = .init(false);

fn on_shutdown_signal(_: std.posix.SIG) callconv(.c) void {
    shutdown_requested.store(true, .monotonic);
}

/// How long a shutdown waits for connections to finish before going anyway.
///
/// Bounded because `systemd`'s `TimeoutStopSec` is bounded: a shutdown that
/// waits forever for one stuck client is a shutdown that gets `SIGKILL`ed, and
/// then nothing was drained *and* no checkpoint ran. Going after a bounded wait
/// is strictly better than being killed at an arbitrary point.
pub const default_drain_ms: i64 = 10_000;

pub const Server = struct {
    gpa: std.mem.Allocator,
    port: u16,
    bind_ip: []const u8,
    oid_gen: bson.ObjectIdGen,
    /// Every connection ever accepted. Monotonic, never decremented: it is
    /// `totalCreated`, and it is what names a connection in a log line.
    connection_counter: std.atomic.Value(u32),
    /// Connections open **right now**. Incremented in the accept loop before a
    /// handler is spawned and decremented by that handler's `defer`, so the
    /// admitted count can never exceed `max_connections` even transiently.
    ///
    /// This is a separate counter from `connection_counter` and the difference
    /// is the bug it fixes: `serverStatus` reported the monotonic one as
    /// `connections.current`, a number that only ever rises, so a monitoring
    /// tool watching for a connection leak saw one on every healthy server.
    live_connections: std.atomic.Value(u32) = .init(0),
    engine: *db.Engine,
    start_time: std.Io.Timestamp,
    /// Seconds between TTL sweeps; 0 leaves the monitor unspawned. Signed
    /// because that is what std.Io.Duration.fromSeconds takes — the CLI
    /// rejects negatives.
    ttl_sweep_secs: i64,
    /// Seconds between idle-cursor sweeps; 0 leaves that monitor unspawned.
    /// mongod's own `clientCursorMonitorFrequencySecs` default is 4.
    cursor_sweep_secs: i64,
    /// The replica set this server calls itself a member of; empty keeps it a
    /// standalone. What it turns on is not cosmetic -- a driver that sees a
    /// `setName` attaches a transaction number to every write it sends.
    repl_set: []const u8 = "",
    /// Whether a connection must authenticate before it may do anything but
    /// `ping`, `hello` and `isMaster`. Off by default, which keeps every
    /// existing gate meaningful and makes the new behaviour testable on its own.
    auth_required: bool = false,
    /// `hosts`/`me`/`primary`, built once from the bound address by `run`.
    advertised: []const u8 = "",
    /// The most connections served at once. Past it a connection is accepted
    /// and immediately closed, which is what mongod does at
    /// `maxIncomingConnections` -- there is nothing to reply *to* yet, because
    /// refusing before the client's first message is the entire point.
    ///
    /// A limit exists at all because `docs/TIGER_STYLE.md` requires one ("put a
    /// limit on everything"), and because without it each connection costs a
    /// thread plus its buffers with nothing to stop an unauthenticated peer
    /// opening them until the process dies.
    max_connections: u32 = default_max_connections,
    /// How this process was started, for `getCmdLineOpts`. Null leaves that
    /// command answering an empty command line, which is what the unit tests
    /// and the in-process front-ends should see.
    cmd_line: ?*const commands.CmdLine = null,
    /// Milliseconds a connection may stay silent before the reaper closes it;
    /// 0 disables the reaper entirely.
    handshake_timeout_ms: i64 = default_handshake_timeout_ms,
    /// One slot per admissible connection, allocated by `run`. Empty until
    /// then, which is what the in-process front-ends and the unit tests see.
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
        // **The server had no signal handler at all**, so `systemctl stop` was
        // an abrupt stop: recovery handled it -- the log is a WAL and the crash
        // suites exercise exactly this -- but every ordinary restart paid a
        // full replay for a shutdown that could have checkpointed.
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
        // The address a client is told to reach this server at has to be the
        // one it connected to, or a driver discovers the server a second time
        // under a different name and monitors both.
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
        // counter is guaranteed a slot and the two can never disagree.
        const conns = try self.gpa.alloc(Conn, self.max_connections);
        defer self.gpa.free(conns);
        for (conns) |*c| c.* = .{};
        self.conns = conns;
        defer self.conns = &.{};

        var group: std.Io.Group = .init;
        defer group.cancel(io);

        // The TTL monitor is just another member of the connection group, so
        // the `group.cancel` above stops it with everything else.
        if (self.ttl_sweep_secs > 0) group.async(io, ttl_monitor, .{ io, self });
        // A separate fiber rather than a branch inside ttl_monitor, for two
        // reasons: the cadences differ by more than an order of magnitude (4 s
        // against 60 s), and a TTL sweep that fails must not stop cursors being
        // reclaimed. It is also spawned when TTL sweeping is disabled entirely,
        // which is the configuration the spec runner uses.
        if (self.cursor_sweep_secs > 0) group.async(io, cursor_monitor, .{ io, self });
        // A third monitor rather than a branch in either of the others, for the
        // reason the second one already gives: an unrelated sweep failing must
        // not stop this one, and the cadences have nothing to do with each other.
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
            // **Claim the slot here, not in the handler.** Checking in the
            // accept loop and incrementing inside the spawned handler would
            // admit any number of connections that raced between the two, which
            // is exactly the burst a limit exists to survive. Claim first, and
            // hand the slot back if the claim was over the line.
            const live = self.live_connections.fetchAdd(1, .monotonic) + 1;
            if (live > self.max_connections) {
                _ = self.live_connections.fetchSub(1, .monotonic);
                // Closed without a reply, as mongod closes one past
                // `maxIncomingConnections`: the peer has not sent a request, so
                // there is no request to answer, and reading one to be polite
                // would spend the resource being conserved.
                stream.close(io);
                std.log.warn("refused a connection: at the limit of {d}", .{
                    self.max_connections,
                });
                continue;
            }
            // The counter said there is room, so a free slot must exist: both
            // are sized `max_connections` and both are released together.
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
            // No compare-exchange, and it is not an oversight: the accept loop
            // is the only writer that ever stores a *non-zero* id, and it is
            // one fiber. The only concurrent write is a departing handler
            // storing 0, which can free a slot under this scan but never take
            // one. So a plain load-then-store cannot lose a race.
            if (c.id.load(.acquire) != 0) continue;
            c.handle = stream.socket.handle;
            c.accepted_ms = now_ms;
            c.spoke.store(false, .monotonic);
            // Published last: `id` is what tells the reaper the rest of this
            // slot is real, so everything it reads must already be written.
            c.id.store(self.connection_counter.fetchAdd(1, .monotonic), .release);
            return @intCast(i);
        }
        // Unreachable while the counter and the slots agree, and a graceful
        // refusal rather than an assert on purpose: an accounting slip should
        // cost one connection, not abort a database.
        return null;
    }

    fn release_slot(self: *Server, slot: u32) void {
        self.conns[slot].id.store(0, .release);
    }
};

/// Expire documents under TTL indexes every `ttl_sweep_secs` seconds, until
/// the group is canceled. The sweep takes the catalog lock and one
/// collection's write lock at a time, exactly like a write command; a sweep
/// failure is logged rather than fatal, since the next one will retry.
fn ttl_monitor(io: std.Io, server: *Server) error{Canceled}!void {
    const interval: std.Io.Duration = .fromSeconds(server.ttl_sweep_secs);
    while (true) {
        // Sleep first: at startup the engine has just replayed the log, and
        // an immediate sweep would race the listener's first connections for
        // the collection locks.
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

/// Reap what has gone idle, until the group is canceled: cursors nobody has
/// touched, transactions nobody has committed, and sessions nobody has used.
/// Takes no engine lock -- every registry it touches owns a leaf mutex.
fn cursor_monitor(io: std.Io, server: *Server) error{Canceled}!void {
    const interval: std.Io.Duration = .fromSeconds(server.cursor_sweep_secs);
    while (true) {
        // Sleep first, for the same reason the TTL monitor does: at startup
        // there is nothing to reap and the listener wants the CPU.
        try std.Io.sleep(io, interval, .awake);
        const now_ms = std.Io.Timestamp.now(io, .real).toMilliseconds();
        if (server.node) |node| node.enter() catch continue;
        defer if (server.node) |node| node.leave();
        _ = server.engine.cursors.sweep(io, now_ms);
        // The session table rides the same tick rather than growing a fourth
        // fiber: both are leaf-locked registries, neither takes an engine lock,
        // and the cursor cadence (4 s) is finer than either timeout needs.
        //
        // `sweep` had been written since M4.5 and **called by nothing in
        // production** -- only by its own tests -- so a session table only ever
        // grew until the process ended. `abort_expired_transactions` is the
        // half that matters sooner: an open transaction pins a slab snapshot,
        // so an abandoned one costs disk for as long as it survives.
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

/// Ask the kernel to tell us about SIGTERM and SIGINT.
///
/// `std.Io.Threaded` already installs its own handler for `SIGIO` (that is how
/// it delivers cancellation) and for `SIGPIPE`; these two are untouched by it,
/// so there is nothing to chain to and the previous disposition is not saved.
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
/// **Why a polling fiber and not the signal handler itself.** A handler may not
/// allocate, take a lock, or log; a checkpoint does all three. And it cannot
/// unwind `run` either -- the accept loop is parked in `accept(2)` and the
/// connection handlers are parked in `read(2)`, so there is no stack to return
/// through. So the handler stores a flag and this fiber does the work.
///
/// **What it does and does not guarantee.** It stops nothing already running:
/// an in-flight command is not interrupted, it is waited for, and past the
/// drain deadline it is abandoned. That is safe rather than merely tolerable,
/// because an acknowledged write is already fsynced before its reply -- what
/// the checkpoint buys is not durability but a short replay on the next start.
/// A client mid-request sees its connection close, exactly as it would have
/// before this existed.
fn shutdown_monitor(io: std.Io, server: *Server) error{Canceled}!void {
    const tick: std.Io.Duration = .fromMilliseconds(100);
    while (!shutdown_requested.load(.monotonic)) {
        try std.Io.sleep(io, tick, .awake);
    }

    // **Drains operations, not connections, and the difference is the whole
    // correctness of it.** The first version waited for `live_connections` to
    // reach zero, which never happens under an ordinary client: every MongoDB
    // driver keeps a pool of authenticated sockets open and idle, so the drain
    // sat out its entire deadline waiting for something that was not going to
    // occur. `e2e6.js` caught it -- its `stopServer` gives a server five
    // seconds and the default drain is ten, so the harness moved on while the
    // old process still held the database and the next phase opened the same
    // files underneath it.
    //
    // An operation is the thing that can be half-done. An idle connection is
    // not, and closing one costs its client a reconnect and nothing else --
    // which is exactly what it would get from any restart.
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

    // The point of the whole exercise: the next start replays from here rather
    // than from the last checkpoint the write path happened to arm.
    server.engine.checkpoint() catch |err| {
        std.log.warn("shutdown checkpoint failed: {s}", .{@errorName(err)});
    };
    std.log.info("shutdown complete", .{});

    // `exit` rather than unwinding: `run`'s accept loop is inside `accept(2)`
    // and `group.cancel` is a blocking join over handlers parked in `read(2)`,
    // so returning from here would hang rather than finish. Everything that had
    // to be durable is, which is what makes an exit here legitimate.
    std.process.exit(0);
}

/// Close connections that were accepted and never said anything.
///
/// The clock is the handshake's, not the connection's -- see
/// `default_handshake_timeout_ms` for why a general idle timeout would be a bug
/// rather than a hardening. A peer past its budget gets `shutdown(2)`, which
/// makes the read its handler is parked in return so the handler can unwind
/// normally and release its own slot; the reaper never closes the socket or
/// frees the slot itself, for the same reason `cursor.Store.kill` never frees a
/// pinned cursor.
fn handshake_monitor(io: std.Io, server: *Server) error{Canceled}!void {
    // A quarter of the budget, so a connection is closed within 25% of its
    // deadline rather than up to a whole one past it.
    const every_ms: i64 = @max(1000, @divTrunc(server.handshake_timeout_ms, 4));
    const interval: std.Io.Duration = .fromMilliseconds(every_ms);
    while (true) {
        try std.Io.sleep(io, interval, .awake);
        const now_ms = std.Io.Timestamp.now(io, .real).toMilliseconds();
        for (server.conns) |*c| {
            if (c.id.load(.acquire) == 0) continue;
            if (c.spoke.load(.monotonic)) continue;
            if (now_ms -| c.accepted_ms < server.handshake_timeout_ms) continue;
            // Best effort: the handler may be unwinding already, in which case
            // the fd is closed and this is EBADF. Nothing to do about it and
            // nothing to report -- the outcome wanted has happened.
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

/// Entry point required by `Group.async`: must return only `error.Canceled`.
/// Who is on the other end of `stream`.
///
/// **This reaches for `std.posix` against the house style, for the same reason
/// `pager.zig` does and with the same obligation to say so: there is no
/// `std.Io` way to ask.** `std.Io.net.Server.accept` returns a bare `Stream`
/// and keeps no peer address, and nothing on `Stream` exposes one, so the
/// choice is `getpeername(2)` on the handle or not knowing. It is one
/// non-blocking call on an already-accepted socket -- no I/O, nothing to
/// schedule -- which is the narrowest form this exception can take.
///
/// The address had been hardcoded to `"127.0.0.1:0"` since the server was
/// written. That made `whatsmyuri` answer a fixed string to every client, and
/// -- the reason this exists now -- it made the loopback half of the
/// first-user exception in `commands.dispatch` unimplementable, because the
/// dispatch had nothing truthful to test.
///
/// A failure is not fatal and is deliberately **not** treated as loopback: if
/// the peer cannot be identified, it does not get the local caller's
/// privileges. The connection still serves; it just cannot create the first
/// user.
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
            // 127.0.0.0/8 in its entirety, which is what the kernel treats as
            // loopback -- not just 127.0.0.1.
            return .{ .desc = desc, .loopback = octets[0] == 127 };
        },
        std.posix.AF.INET6 => {
            const in6: *const std.posix.sockaddr.in6 = @ptrCast(@alignCast(&addr));
            const port = std.mem.bigToNative(u16, in6.port);
            const b = in6.addr;
            // Eight groups, longhand. Not the RFC 5952 canonical form -- no
            // `::` run-elision and no v4-mapped dotted tail -- because this
            // string is for a human reading a log line or `whatsmyuri`, and an
            // unabbreviated address is unambiguous where an abbreviated one
            // needs a reader who knows the rule. Nothing parses it back.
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
            // `::1`, and the v4-mapped form `::ffff:127.0.0.0/8` -- a v4 client
            // reaching a dual-stack listener arrives as the latter, so testing
            // only `::1` would deny the exception to an ordinary local client.
            const is_v6_loopback = std.mem.eql(u8, &b, &@as([15]u8, @splat(0)) ++ [_]u8{1});
            const is_v4_mapped_loopback = std.mem.eql(u8, b[0..12], &@as([10]u8, @splat(0)) ++
                [_]u8{ 0xff, 0xff }) and b[12] == 127;
            return .{ .desc = desc, .loopback = is_v6_loopback or is_v4_mapped_loopback };
        },
        // A unix socket has no address to print and is as local as it gets.
        std.posix.AF.UNIX => return .{ .desc = "unix", .loopback = true },
        else => return .{ .desc = "unknown", .loopback = false },
    }
}

fn handle_connection(
    io: std.Io,
    stream: std.Io.net.Stream,
    server: *Server,
    slot: u32,
) error{Canceled}!void {
    // The slot was claimed by the accept loop, so it is released here and on
    // every path out -- including the `catch {}` below, which swallows the
    // error a connection dies with. A `defer` in `handle_connection_inner`
    // would do the same, but releasing next to nothing else keeps the pairing
    // with the accept loop's `fetchAdd` visible in one place.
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

    // Minted by `claim_slot` and stored in the slot, rather than taken here:
    // two `fetchAdd`s on one counter would number every connection twice.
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
        // A pooled connection lives for hours, and one bulk insert or one large
        // batch used to pin its peak -- up to 48 MiB each way -- for all of them.
        trim_buffer(server.gpa, &msg_buf);
        trim_buffer(server.gpa, &out_buf);
        var len_bytes: [4]u8 = undefined;
        reader.interface.readSliceAll(&len_bytes) catch return; // clean client disconnect (EOF or RST)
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

        // A complete message has arrived, so this peer is no longer a silent
        // one and the handshake reaper leaves it alone from here on. Set after
        // the *body* read rather than after the length: four bytes and then
        // nothing is exactly the shape being defended against.
        server.conns[slot].spoke.store(true, .monotonic);

        // **OP_COMPRESSED is unwrapped here and nowhere else.** Everything above
        // this line sees an ordinary OP_MSG, which is the point: compression is a
        // property of the transport, and a dispatch that had to know about it
        // would be a dispatch that could forget.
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
            // **A body this server will not parse is answered rather than
            // dropped, when there is enough of a message to answer.** The header
            // is sixteen bytes and it parsed -- that is where `requestID` and
            // the opcode came from -- so a reply can name what it is responding
            // to. Closing the socket used to be the only answer, and a client
            // then cannot tell "your document was too deeply nested" from "the
            // server died".
            //
            // The one case still closed is a message too short to hold a header,
            // where there is no `requestID` to respond to and nothing to say it
            // with.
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

        // The envelope -- dispatch, the partial-reply discard, the write-concern
        // and cluster-time fields -- is `commands.execute`, so this front-end and the
        // wasm one cannot answer the same command differently. What is left here
        // is the logging, which is the part that legitimately differs: this one
        // has a connection to name.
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
        // Compressed only if the handshake agreed to it, and only the reply --
        // the request's own framing is the client's choice, not ours. A failure
        // to compress sends the message plain rather than dropping it: the client
        // reads either, because the opcode says which it got.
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
