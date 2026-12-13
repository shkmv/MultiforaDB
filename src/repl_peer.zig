//! One outbound connection to another cluster member, speaking the client wire
//! protocol to its internal commands. Authenticated with the shared key before
//! any other command (docs/P4_CLUSTER_DESIGN_REVIEW.md §1, §4).
//!
//! Timeouts are a watchdog, not socket options. `std.Io.Threaded` treats
//! EAGAIN from a timed-out blocking read as a bug, so `SO_RCVTIMEO` cannot be
//! used. A call publishes its deadline. `expire`, run by the member's timer,
//! shuts the socket down once the deadline passes, so the blocked read or write
//! returns and the call fails. `server.handshake_monitor` works the same way.
const std = @import("std");
const atomic = @import("atomic.zig");
const bson = @import("bson.zig");
const wire = @import("wire.zig");
const meta = @import("repl_meta.zig");

/// Under the cluster simulator (src/vopr_cluster.zig) sockets are the
/// simulated network's: no descriptor reaches the OS.
const simulated = @hasDecl(@import("root"), "multifora_simulated_io");

pub const Error = error{
    PeerUnreachable,
    PeerAuthFailed,
    PeerProtocol,
    PeerTimeout,
};

pub const Client = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    /// "host:port" exactly as the config names the member.
    host: []const u8,
    key: *const meta.Key,
    set_name: []const u8,
    stream: ?std.Io.net.Stream = null,
    read_buf: [64 * 1024]u8 = undefined,
    write_buf: [64 * 1024]u8 = undefined,
    request_id: u32 = 1,
    /// Milliseconds since the epoch past which the call in flight is abandoned;
    /// zero when idle. The socket handle is published beside it.
    deadline_ms: atomic.Value(i64) = .init(0),
    handle: std.atomic.Value(i32) = .init(-1),
    out: std.ArrayListUnmanaged(u8) = .empty,
    in: std.ArrayListUnmanaged(u8) = .empty,

    pub fn init(
        gpa: std.mem.Allocator,
        io: std.Io,
        host: []const u8,
        key: *const meta.Key,
        set_name: []const u8,
    ) Client {
        return .{ .gpa = gpa, .io = io, .host = host, .key = key, .set_name = set_name };
    }

    pub fn deinit(self: *Client) void {
        self.disconnect();
        self.out.deinit(self.gpa);
        self.in.deinit(self.gpa);
    }

    pub fn disconnect(self: *Client) void {
        if (self.stream) |s| {
            self.handle.store(-1, .release);
            s.close(self.io);
        }
        self.stream = null;
    }

    /// Shut down a call that has outlived its deadline. Safe from any thread.
    pub fn expire(self: *Client, now_ms: i64) void {
        const deadline = self.deadline_ms.load(.acquire);
        if (deadline == 0 or now_ms < deadline) return;
        const fd = self.handle.load(.acquire);
        if (fd < 0) return;
        if (simulated) {
            const s: std.Io.net.Stream = .{ .socket = .{ .handle = fd, .address = undefined } };
            s.shutdown(self.io, .both) catch {};
            return;
        }
        _ = std.posix.system.shutdown(fd, std.posix.SHUT.RDWR);
    }

    /// Send one command and return its reply. A failure leaves the client
    /// disconnected; the next call reconnects and authenticates again.
    pub fn call(
        self: *Client,
        arena: std.mem.Allocator,
        body: []const bson.Pair,
        timeout_ms: i64,
    ) !bson.Document {
        const deadline = now(self.io) + timeout_ms;
        self.deadline_ms.store(deadline, .release);
        defer self.deadline_ms.store(0, .release);
        errdefer self.disconnect();
        if (self.stream == null) try self.connect(arena, deadline);
        return self.round_trip(arena, body);
    }

    fn connect(self: *Client, arena: std.mem.Allocator, deadline_ms: i64) !void {
        const colon = std.mem.lastIndexOfScalar(u8, self.host, ':') orelse return error.PeerProtocol;
        const port = std.fmt.parseInt(u16, self.host[colon + 1 ..], 10) catch return error.PeerProtocol;
        const name = self.host[0..colon];
        const address = if (std.mem.eql(u8, name, "localhost"))
            try std.Io.net.IpAddress.parse("127.0.0.1", port)
        else
            std.Io.net.IpAddress.resolve(self.io, name, port) catch return error.PeerUnreachable;
        const remaining = @max(1, deadline_ms - now(self.io));
        const stream: std.Io.net.Stream = if (simulated)
            // The simulated network has no file descriptors to poll; its
            // connect takes the timeout itself.
            address.connect(self.io, .{ .mode = .stream, .timeout = .{ .duration = .{
                .raw = .fromMilliseconds(remaining),
                .clock = .awake,
            } } }) catch |err| return if (err == error.Timeout) error.PeerTimeout else error.PeerUnreachable
        else
            .{ .socket = .{ .handle = try connect_bounded(address, remaining), .address = address } };
        self.stream = stream;
        self.handle.store(stream.socket.handle, .release);
        try self.authenticate(arena);
    }

    /// Both directions: the server proves the key before the client does, so
    /// an impostor learns nothing it could replay.
    fn authenticate(self: *Client, arena: std.mem.Allocator) !void {
        var client_nonce: [meta.nonce_len]u8 = undefined;
        self.io.random(&client_nonce);
        const first = try self.round_trip(arena, &.{
            .{ .key = "mfPeerAuth", .value = .{ .int32 = 1 } },
            .{ .key = "setName", .value = .{ .string = self.set_name } },
            .{ .key = "nonce", .value = .{ .binary = .{ .subtype = 0, .data = &client_nonce } } },
            .{ .key = "$db", .value = .{ .string = "admin" } },
        });
        try expect_ok(first);
        const server_nonce = binary_field(first, "nonce", meta.nonce_len) orelse return error.PeerAuthFailed;
        const server_proof = binary_field(first, "proof", 32) orelse return error.PeerAuthFailed;
        const expected = meta.proof(self.key, .server, self.set_name, &client_nonce, server_nonce[0..meta.nonce_len]);
        if (!meta.proof_matches(&expected, server_proof)) return error.PeerAuthFailed;
        const mine = meta.proof(self.key, .client, self.set_name, &client_nonce, server_nonce[0..meta.nonce_len]);
        const second = try self.round_trip(arena, &.{
            .{ .key = "mfPeerAuth", .value = .{ .int32 = 2 } },
            .{ .key = "proof", .value = .{ .binary = .{ .subtype = 0, .data = &mine } } },
            .{ .key = "$db", .value = .{ .string = "admin" } },
        });
        try expect_ok(second);
    }

    fn round_trip(self: *Client, arena: std.mem.Allocator, body: []const bson.Pair) !bson.Document {
        const stream = self.stream orelse return error.PeerUnreachable;
        self.out.clearRetainingCapacity();
        const id = self.request_id;
        self.request_id +%= 1;
        try wire.write_message(self.gpa, id, 0, 0, body, &self.out);
        var writer = stream.writer(self.io, &self.write_buf);
        writer.interface.writeAll(self.out.items) catch return error.PeerUnreachable;
        writer.interface.flush() catch return error.PeerUnreachable;

        var reader = stream.reader(self.io, &self.read_buf);
        var len_bytes: [4]u8 = undefined;
        reader.interface.readSliceAll(&len_bytes) catch return error.PeerUnreachable;
        const total = std.mem.readInt(u32, &len_bytes, .little);
        if (total < 21 or total > wire.max_message_size) return error.PeerProtocol;
        self.in.clearRetainingCapacity();
        try self.in.resize(self.gpa, total);
        @memcpy(self.in.items[0..4], &len_bytes);
        reader.interface.readSliceAll(self.in.items[4..]) catch return error.PeerUnreachable;
        if (std.mem.readInt(u32, self.in.items[8..12], .little) != id) return error.PeerProtocol;
        if (std.mem.readInt(i32, self.in.items[12..16], .little) != wire.op_code_msg) {
            return error.PeerProtocol;
        }
        // flags (4) and the body section's kind byte (1), then one document.
        if (self.in.items[20] != 0) return error.PeerProtocol;
        return bson.Document.parse(arena, self.in.items[21..]) catch error.PeerProtocol;
    }
};

/// A blocking socket connected within `timeout_ms`. `std.Io.Threaded` does not
/// implement a connect timeout yet, and a peer address that drops SYNs would
/// otherwise hold the caller for minutes. So the connect is non-blocking and
/// polled, and the socket is made blocking again for the I/O that follows.
fn connect_bounded(address: std.Io.net.IpAddress, timeout_ms: i64) !std.posix.fd_t {
    const posix = std.posix;
    const sys = posix.system;
    var storage: posix.sockaddr.storage = undefined;
    var len: posix.socklen_t = undefined;
    const family: u32 = switch (address) {
        .ip4 => |a| blk: {
            const sa: posix.sockaddr.in = .{
                .port = std.mem.nativeToBig(u16, a.port),
                .addr = @bitCast(a.bytes),
            };
            @memcpy(std.mem.asBytes(&storage)[0..@sizeOf(posix.sockaddr.in)], std.mem.asBytes(&sa));
            len = @sizeOf(posix.sockaddr.in);
            break :blk posix.AF.INET;
        },
        .ip6 => |a| blk: {
            const sa: posix.sockaddr.in6 = .{
                .port = std.mem.nativeToBig(u16, a.port),
                .addr = a.bytes,
                .flowinfo = 0,
                .scope_id = 0,
            };
            @memcpy(std.mem.asBytes(&storage)[0..@sizeOf(posix.sockaddr.in6)], std.mem.asBytes(&sa));
            len = @sizeOf(posix.sockaddr.in6);
            break :blk posix.AF.INET6;
        },
    };
    const opened = sys.socket(family, posix.SOCK.STREAM, posix.IPPROTO.TCP);
    if (posix.errno(opened) != .SUCCESS) return error.PeerUnreachable;
    const fd: posix.fd_t = @intCast(opened);
    errdefer _ = sys.close(fd);
    const nonblock: u32 = @bitCast(posix.O{ .NONBLOCK = true });
    const result = sys.fcntl(fd, posix.F.GETFL, @as(u32, 0));
    if (posix.errno(result) != .SUCCESS) return error.PeerUnreachable;
    const flags: u32 = @intCast(result);
    if (posix.errno(sys.fcntl(fd, posix.F.SETFL, flags | nonblock)) != .SUCCESS) {
        return error.PeerUnreachable;
    }
    switch (posix.errno(sys.connect(fd, @ptrCast(&storage), len))) {
        .SUCCESS => {},
        .INPROGRESS => {
            var fds = [_]posix.pollfd{.{ .fd = fd, .events = posix.POLL.OUT, .revents = 0 }};
            const ready = posix.poll(&fds, @intCast(@min(timeout_ms, std.math.maxInt(i32)))) catch
                return error.PeerUnreachable;
            if (ready == 0) return error.PeerTimeout;
            var code: i32 = 0;
            var code_len: posix.socklen_t = @sizeOf(i32);
            if (posix.errno(sys.getsockopt(fd, posix.SOL.SOCKET, posix.SO.ERROR, @ptrCast(&code), &code_len)) != .SUCCESS or
                code != 0)
            {
                return error.PeerUnreachable;
            }
        },
        else => return error.PeerUnreachable,
    }
    if (posix.errno(sys.fcntl(fd, posix.F.SETFL, flags & ~nonblock)) != .SUCCESS) {
        return error.PeerUnreachable;
    }
    const one: i32 = 1;
    posix.setsockopt(fd, posix.IPPROTO.TCP, posix.TCP.NODELAY, std.mem.asBytes(&one)) catch {};
    return fd;
}

pub fn expect_ok(reply: bson.Document) !void {
    const ok = reply.get("ok") orelse return error.PeerProtocol;
    if (!ok.is_number() or ok.as_f128() != 1) {
        const code = reply.get("code") orelse bson.Value.null;
        if (code == .int32 and code.int32 == 18) return error.PeerAuthFailed;
        return error.PeerProtocol;
    }
}

pub fn binary_field(doc: bson.Document, name: []const u8, len: usize) ?[]const u8 {
    return switch (doc.get(name) orelse return null) {
        .binary => |b| if (b.data.len == len) b.data else null,
        else => null,
    };
}

fn now(io: std.Io) i64 {
    return std.Io.Timestamp.now(io, .real).toMilliseconds();
}
