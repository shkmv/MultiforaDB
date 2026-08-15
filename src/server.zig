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
    /// Whether a connection must authenticate before it may do anything but
    /// `ping`, `hello` and `isMaster`. Off by default, which keeps every
    /// existing gate meaningful and makes the new behaviour testable on its own.
    auth_required: bool = false,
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
        .auth_required = server.auth_required,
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
                std.debug.print("multiforadb: undecompressable request on conn {d}: {s}\n", .{
                    connection_id, @errorName(err),
                });
                return;
            };
            unwrapped = plain;
            break :blk plain;
        };

        var msg = wire.Message.parse(server.gpa, request) catch |err| {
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
            std.debug.print("multiforadb: bad message on conn {d}: {s} (opCode {d})\n", .{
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
            std.debug.print("multiforadb: dispatch error on conn {d} cmd {s}: {s}\n", .{
                connection_id,
                msg.command_name(),
                @errorName(err),
            });
        }

        // False means the request set `moreToCome` and there is nothing to send;
        // see `wire.finish` for why answering anyway desyncs the connection.
        const sending = wire.finish(
            server.gpa,
            &msg,
            &reply,
            reply_request_id,
            &out_buf,
        ) catch |err| {
            std.debug.print("multiforadb: reply build error on conn {d}: {s}\n", .{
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
