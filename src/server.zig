//! TCP server speaking the MongoDB wire protocol. Accept loop dispatches each
//! connection onto the Io worker pool; a connection is handled until the peer
//! closes it or a protocol error occurs.

const std = @import("std");
const bson = @import("bson.zig");
const wire = @import("wire.zig");
const commands = @import("commands.zig");
const db = @import("db.zig");

pub const Server = struct {
    gpa: std.mem.Allocator,
    port: u16,
    bind_ip: []const u8,
    oid_gen: bson.ObjectIdGen,
    connection_counter: std.atomic.Value(u32),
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
    /// `hosts`/`me`/`primary`, built once from the bound address by `run`.
    advertised: []const u8 = "",

    pub fn run(self: *Server) !void {
        // Unbounded async limit: connection handlers otherwise fall back to
        // running inline on the accept-loop fiber once busy_count hits the
        // default cpu_count-1, which blocks accept() for the handler's
        // lifetime and stalls new connections (handshake timeouts). With an
        // unlimited limit the pool spawns a thread per live connection.
        var threaded: std.Io.Threaded = std.Io.Threaded.init(self.gpa, .{ .async_limit = .unlimited });
        defer threaded.deinit();
        const io = threaded.io();

        var addr = try std.Io.net.IpAddress.parse(self.bind_ip, self.port);
        var listener = try addr.listen(io, .{ .reuse_address = true });
        defer listener.deinit(io);

        std.debug.print("multiforadb: listening on {s}:{d}\n", .{ self.bind_ip, self.port });
        // The address a client is told to reach this server at has to be the
        // one it connected to, or a driver discovers the server a second time
        // under a different name and monitors both.
        const advertised = try std.fmt.allocPrint(self.gpa, "{s}:{d}", .{ self.bind_ip, self.port });
        defer self.gpa.free(advertised);
        self.advertised = advertised;
        if (self.repl_set.len > 0) {
            std.debug.print("multiforadb: advertising replica set '{s}' as {s}\n", .{
                self.repl_set,
                advertised,
            });
        }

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

        while (true) {
            const stream = listener.accept(io) catch |err| switch (err) {
                error.Canceled => return,
                else => {
                    std.debug.print("multiforadb: accept error: {s}\n", .{@errorName(err)});
                    continue;
                },
            };
            group.async(io, handle_connection, .{ io, stream, self });
        }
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
        _ = server.engine.ttl_sweep(now_ms) catch |err| {
            std.debug.print("multiforadb: TTL sweep failed: {s}\n", .{@errorName(err)});
            continue;
        };
        if (server.engine.take_checkpoint()) {
            server.engine.checkpoint() catch |err| {
                std.debug.print("multiforadb: checkpoint failed: {s}\n", .{@errorName(err)});
                server.engine.checkpoint_pending.store(true, .release);
            };
        }
        if (server.engine.take_compact()) {
            server.engine.compact() catch |err| {
                std.debug.print("multiforadb: compaction failed: {s}\n", .{@errorName(err)});
            };
        }
    }
}

/// Reap cursors nobody has touched for `cursor_timeout_ms`, until the group is
/// canceled. Takes no engine lock: a cursor owns its own arena, and the store's
/// mutex is a leaf.
fn cursor_monitor(io: std.Io, server: *Server) error{Canceled}!void {
    const interval: std.Io.Duration = .fromSeconds(server.cursor_sweep_secs);
    while (true) {
        // Sleep first, for the same reason the TTL monitor does: at startup
        // there is nothing to reap and the listener wants the CPU.
        try std.Io.sleep(io, interval, .awake);
        const now_ms = std.Io.Timestamp.now(io, .real).toMilliseconds();
        _ = server.engine.cursors.sweep(io, now_ms);
    }
}

/// Entry point required by `Group.async`: must return only `error.Canceled`.
fn handle_connection(io: std.Io, stream: std.Io.net.Stream, server: *Server) error{Canceled}!void {
    handle_connection_inner(io, stream, server) catch {};
}

fn handle_connection_inner(io: std.Io, stream: std.Io.net.Stream, server: *Server) !void {
    defer stream.close(io);

    const connection_id = server.connection_counter.fetchAdd(1, .monotonic);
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
        .client_desc = "127.0.0.1:0",
        .engine = server.engine,
        .server_start = server.start_time,
        .repl_set = if (server.repl_set.len > 0) server.repl_set else null,
        .me = server.advertised,
    };

    while (true) {
        var len_bytes: [4]u8 = undefined;
        reader.interface.readSliceAll(&len_bytes) catch return; // clean client disconnect (EOF or RST)
        const total: u32 = std.mem.readInt(u32, &len_bytes, .little);
        if (total < 16 or total > wire.max_message_size) {
            std.debug.print("multiforadb: bad message length {d} on conn {d}\n", .{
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
            std.debug.print("multiforadb: read error on conn {d}: {s} (body, len {d})\n", .{
                connection_id,
                @errorName(err),
                total,
            });
            return;
        };

        var msg = wire.Message.parse(server.gpa, msg_buf.items) catch |err| {
            // Unparseable request: close the connection.
            const op: i32 = if (msg_buf.items.len >= 16) std.mem.readInt(i32, msg_buf.items[12..16], .little) else 0;
            std.debug.print("multiforadb: bad message on conn {d}: {s} (opCode {d})\n", .{
                connection_id,
                @errorName(err),
                op,
            });
            return;
        };
        defer msg.deinit();

        reply.reset();

        commands.dispatch(&ctx, &msg, &reply) catch |err| {
            // Discard any partial reply (the client would read the first
            // ok field, which may already say 1) and send a clean error.
            std.debug.print("multiforadb: dispatch error on conn {d} cmd {s}: {s}\n", .{
                connection_id,
                msg.command_name(),
                @errorName(err),
            });
            reply.pairs.clearRetainingCapacity();
            reply.put_error(
                @intFromEnum(commands.ErrorCode.internal_error),
                "InternalError",
                "internal error",
            ) catch return;
        };
        // One place, after every path through dispatch including the ones that
        // wrote an error: measured, a replica set puts these on an error reply
        // too, so they belong to the envelope rather than to any result.
        commands.add_write_concern_error(&ctx, &reply) catch {};
        commands.add_cluster_time(&ctx, &reply) catch {};

        // An OP_MSG request with moreToCome set is fire-and-forget: the driver
        // will not read a reply, so sending one leaves it unread in the socket
        // and every later command on this connection reads the wrong one. The
        // command still runs -- only the reply is suppressed.
        //
        // This is not an obscure corner. The Node driver sends `endSessions`
        // with `writeConcern: {w: 0}` when a client closes, and every
        // unacknowledged write uses the same mechanism. Ignoring the flag
        // desynced the connection on first use, which surfaced as an
        // unrelated-looking timeout on the *next* command:
        //
        //   insert crud-v1.coll ... Command failed, durationMS: 8004,
        //   failure: 'connection 2 to 127.0.0.1:27222 timed out'
        //
        // The engine was answering in microseconds the whole time; the driver
        // was waiting for a reply it had already been sent, out of order.
        if (msg.op_code == wire.op_code_msg and msg.more_to_come()) continue;

        out_buf.clearRetainingCapacity();
        const built = if (msg.op_code == wire.op_code_query)
            wire.write_reply_query(server.gpa, reply_request_id, msg.request_id, reply.pairs.items, &out_buf)
        else
            reply.build(server.gpa, reply_request_id, msg.request_id, &out_buf);
        built catch |err| {
            std.debug.print("multiforadb: reply build error on conn {d}: {s}\n", .{
                connection_id,
                @errorName(err),
            });
            return;
        };
        reply_request_id +%= 1;
        writer.interface.writeAll(out_buf.items) catch |err| {
            std.debug.print("multiforadb: write error on conn {d}: {s}\n", .{
                connection_id,
                @errorName(err),
            });
            return;
        };
        writer.interface.flush() catch |err| {
            std.debug.print("multiforadb: flush error on conn {d}: {s}\n", .{
                connection_id,
                @errorName(err),
            });
            return;
        };
    }
}
