//! The simulated network behind `sim_io`: TCP-shaped streams between machines
//! on one address (127.0.0.1, a port per listener). Bytes arrive in order after
//! a seeded latency, reads return arbitrary short counts, a closed end delivers
//! FIN after its data, and a crashed machine's peers see a reset.
//!
//! Partitions come in two kinds, chosen by the harness per seed: `reset`
//! breaks every connection across the cut at once (a fast failure), and
//! `blackhole` holds every byte sent across it until the cut heals (TCP over a
//! dead link -- only the members' own timeouts get them out).

const std = @import("std");
const Io = std.Io;
const net = Io.net;
const sim = @import("sim_io.zig");
const assert = @import("assert.zig").assert;

const first_fd: i32 = 1 << 28;
const never: u64 = std.math.maxInt(u64);
const machines_max = 16;

const Segment = struct {
    deliver_ns: u64,
    bytes: []u8,
    /// Sent across a blackholed cut: waits for `heal`.
    held: bool,
};

const Stream = struct {
    machine: sim.MachineId,
    peer: i32,
    port: u16,
    /// What the peer sent us, in order.
    inbox: std.ArrayListUnmanaged(Segment) = .empty,
    /// Bytes of `inbox[0]` already read.
    consumed: usize = 0,
    /// The peer closed or shut down its sending side: EOF once `inbox` drains.
    fin_ns: u64 = never,
    reset: bool = false,
    recv_shutdown: bool = false,
    send_shutdown: bool = false,
    /// When the last segment toward the peer is due: keeps delivery in order.
    last_sent_ns: u64 = 0,
};

const Listener = struct {
    machine: sim.MachineId,
    port: u16,
    backlog: std.ArrayListUnmanaged(struct { fd: i32, ready_ns: u64 }) = .empty,
};

const Socket = union(enum) {
    stream: Stream,
    listener: Listener,
};

pub const PartitionMode = enum { reset, blackhole };

pub const Net = struct {
    gpa: std.mem.Allocator,
    sockets: std.AutoArrayHashMapUnmanaged(i32, Socket) = .empty,
    next_fd: i32 = first_fd,
    next_port: u16 = 40000,
    latency_ns_min: u64 = 100_000,
    latency_ns_max: u64 = 2_000_000,
    partition_mode: PartitionMode = .reset,
    /// `cut[a][b]`: nothing gets from machine a to machine b. Symmetric.
    cut: [machines_max][machines_max]bool = @splat(@splat(false)),
    /// Machines with no listener and no sockets: connecting to them is refused.
    down: [machines_max]bool = @splat(false),
    /// Bytes sent from machine a to machine b and not held at a cut, for the
    /// cluster VOPR's `--viz`. Nothing in the simulation reads it.
    sent_bytes: [machines_max][machines_max]u64 = @splat(@splat(0)),

    pub fn init(gpa: std.mem.Allocator) Net {
        return .{ .gpa = gpa };
    }

    pub fn deinit(self: *Net) void {
        for (self.sockets.values()) |*s| self.free_socket(s);
        self.sockets.deinit(self.gpa);
    }

    fn free_socket(self: *Net, s: *Socket) void {
        switch (s.*) {
            .stream => |*st| {
                for (st.inbox.items) |seg| self.gpa.free(seg.bytes);
                st.inbox.deinit(self.gpa);
            },
            .listener => |*l| l.backlog.deinit(self.gpa),
        }
    }

    fn index(machine: sim.MachineId) usize {
        return if (machine == sim.machine_harness) machines_max - 1 else machine;
    }

    /// Bytes from `a` to `b` since the last call.
    pub fn take_sent(self: *Net, a: sim.MachineId, b: sim.MachineId) u64 {
        defer self.sent_bytes[index(a)][index(b)] = 0;
        return self.sent_bytes[index(a)][index(b)];
    }

    pub fn is_cut(self: *const Net, a: sim.MachineId, b: sim.MachineId) bool {
        return self.cut[index(a)][index(b)];
    }

    // -- the harness's controls ---------------------------------------------

    /// Cut the link between `a` and `b` both ways.
    pub fn partition(self: *Net, s: *sim.SimIo, a: sim.MachineId, b: sim.MachineId) void {
        self.cut[index(a)][index(b)] = true;
        self.cut[index(b)][index(a)] = true;
        if (self.partition_mode != .reset) return;
        for (self.sockets.keys(), self.sockets.values()) |fd, *sock| {
            if (sock.* != .stream) continue;
            const st = &sock.stream;
            const peer = self.sockets.getPtr(st.peer) orelse continue;
            if (peer.* != .stream) continue;
            const pm = peer.stream.machine;
            if ((st.machine == a and pm == b) or (st.machine == b and pm == a)) {
                st.reset = true;
                s.wake_io(@intCast(fd));
            }
        }
    }

    /// Every cut heals; bytes held at a blackhole leave now, in order.
    pub fn heal(self: *Net, s: *sim.SimIo) void {
        self.cut = @splat(@splat(false));
        const r = s.random();
        for (self.sockets.values()) |*sock| {
            if (sock.* != .stream) continue;
            var at = s.now_ns;
            for (sock.stream.inbox.items) |*seg| {
                if (!seg.held) {
                    at = @max(at, seg.deliver_ns);
                    continue;
                }
                at = @max(at, s.now_ns + self.latency(r));
                seg.deliver_ns = at;
                seg.held = false;
            }
        }
    }

    fn latency(self: *const Net, r: std.Random) u64 {
        return r.intRangeAtMost(u64, self.latency_ns_min, self.latency_ns_max);
    }

    // -- the scheduler's hooks ----------------------------------------------

    /// The earliest moment after `now` something becomes readable or
    /// acceptable. An event already due was handed out by `deliver`; one nobody
    /// waits on must not count, or the scheduler spins on it forever.
    pub fn next_event_ns(self: *const Net, now: u64) ?u64 {
        var next: ?u64 = null;
        for (self.sockets.values()) |sock| {
            const at: u64 = switch (sock) {
                .stream => |st| blk: {
                    var t = st.fin_ns;
                    if (st.inbox.items.len > 0 and !st.inbox.items[0].held) t = @min(t, st.inbox.items[0].deliver_ns);
                    break :blk t;
                },
                .listener => |l| if (l.backlog.items.len > 0) l.backlog.items[0].ready_ns else never,
            };
            if (at == never or at <= now) continue;
            next = if (next) |n| @min(n, at) else at;
        }
        return next;
    }

    /// Wake whoever waits on a socket that has something for them by `now`.
    pub fn deliver(self: *Net, s: *sim.SimIo, now: u64) void {
        for (self.sockets.keys(), self.sockets.values()) |fd, sock| {
            const ready = switch (sock) {
                .stream => |st| st.reset or st.fin_ns <= now or
                    (st.inbox.items.len > 0 and !st.inbox.items[0].held and st.inbox.items[0].deliver_ns <= now),
                .listener => |l| l.backlog.items.len > 0 and l.backlog.items[0].ready_ns <= now,
            };
            if (ready) s.wake_io(@intCast(fd));
        }
    }

    /// A machine loses power: its sockets vanish and their peers are reset.
    pub fn crash(self: *Net, s: *sim.SimIo, machine: sim.MachineId) void {
        var i: usize = 0;
        while (i < self.sockets.count()) {
            const owner = switch (self.sockets.values()[i]) {
                .stream => |st| st.machine,
                .listener => |l| l.machine,
            };
            if (owner != machine) {
                i += 1;
                continue;
            }
            var sock = self.sockets.values()[i];
            if (sock == .stream) self.reset_peer(s, sock.stream.peer);
            if (sock == .listener) for (sock.listener.backlog.items) |b| self.reset_peer(s, b.fd);
            self.free_socket(&sock);
            self.sockets.swapRemoveAt(i);
        }
    }

    fn reset_peer(self: *Net, s: *sim.SimIo, fd: i32) void {
        const peer = self.sockets.getPtr(fd) orelse return;
        if (peer.* != .stream) return;
        peer.stream.reset = true;
        s.wake_io(@intCast(fd));
    }

    fn stream_of(self: *Net, fd: i32) ?*Stream {
        const sock = self.sockets.getPtr(fd) orelse return null;
        return if (sock.* == .stream) &sock.stream else null;
    }
};

// ---------------------------------------------------------------------------
// The vtable entries
// ---------------------------------------------------------------------------

fn sim_of(userdata: ?*anyopaque) *sim.SimIo {
    const t: *Io.Threaded = @ptrCast(@alignCast(userdata));
    return @fieldParentPtr("threaded", t);
}

pub fn install(v: *Io.VTable) void {
    v.netListenIp = listen_ip;
    v.netAccept = accept;
    v.netConnectIp = connect_ip;
    v.netClose = close;
    v.netShutdown = shutdown;
    v.netLookup = lookup;
}

fn loopback(port: u16) net.IpAddress {
    return .{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = port } };
}

fn port_of(address: *const net.IpAddress) u16 {
    return switch (address.*) {
        .ip4 => |a| a.port,
        .ip6 => |a| a.port,
    };
}

fn listen_ip(u: ?*anyopaque, address: *const net.IpAddress, _: net.IpAddress.ListenOptions) net.IpAddress.ListenError!net.Socket {
    const s = sim_of(u);
    const n = &s.net;
    const port = port_of(address);
    for (n.sockets.values()) |sock| {
        if (sock == .listener and sock.listener.port == port) return error.AddressInUse;
    }
    const fd = n.next_fd;
    n.next_fd += 1;
    n.sockets.put(n.gpa, fd, .{ .listener = .{ .machine = s.current_machine(), .port = port } }) catch
        return error.SystemResources;
    return .{ .handle = fd, .address = loopback(port) };
}

fn accept(u: ?*anyopaque, server: net.Socket.Handle, _: net.Server.AcceptOptions) net.Server.AcceptError!net.Socket {
    const s = sim_of(u);
    while (true) {
        try s.cancel_point();
        const sock = s.net.sockets.getPtr(server) orelse return error.SocketNotListening;
        if (sock.* != .listener) return error.SocketNotListening;
        const l = &sock.listener;
        if (l.backlog.items.len > 0 and l.backlog.items[0].ready_ns <= s.now_ns) {
            const entry = l.backlog.orderedRemove(0);
            const st = s.net.stream_of(entry.fd) orelse continue;
            return .{ .handle = entry.fd, .address = loopback(st.port) };
        }
        if (s.block(.{ .io = @intCast(server) }, null, true) == .canceled) {
            s.current_task().cancel_requested = false;
            return error.Canceled;
        }
    }
}

fn connect_ip(u: ?*anyopaque, address: *const net.IpAddress, options: net.IpAddress.ConnectOptions) net.IpAddress.ConnectError!net.Socket {
    const s = sim_of(u);
    const n = &s.net;
    try s.cancel_point();
    const me = s.current_machine();
    const r = s.random();
    const deadline = s.deadline_of(options.timeout);
    const port = port_of(address);
    var listener_fd: ?i32 = null;
    for (n.sockets.keys(), n.sockets.values()) |fd, sock| {
        if (sock == .listener and sock.listener.port == port) listener_fd = fd;
    }
    const lfd = listener_fd orelse {
        try wait_until(s, s.now_ns + n.latency(r));
        return error.ConnectionRefused;
    };
    const target = n.sockets.get(lfd).?.listener.machine;
    if (n.is_cut(me, target)) {
        if (n.partition_mode == .reset) {
            try wait_until(s, s.now_ns + n.latency(r));
            return error.ConnectionRefused;
        }
        // A SYN into a blackhole: nothing comes back before the timeout.
        if (deadline) |d| try wait_until(s, d) else try wait_until(s, never - 1);
        return error.Timeout;
    }
    const ready = s.now_ns + n.latency(r);
    const client_fd = n.next_fd;
    const server_fd = n.next_fd + 1;
    n.next_fd += 2;
    const ephemeral = n.next_port;
    n.next_port +%= 1;
    n.sockets.put(n.gpa, client_fd, .{ .stream = .{ .machine = me, .peer = server_fd, .port = port } }) catch
        return error.SystemResources;
    n.sockets.put(n.gpa, server_fd, .{ .stream = .{ .machine = target, .peer = client_fd, .port = ephemeral } }) catch
        return error.SystemResources;
    const l = &n.sockets.getPtr(lfd).?.listener;
    l.backlog.append(n.gpa, .{ .fd = server_fd, .ready_ns = ready }) catch return error.SystemResources;
    try wait_until(s, ready);
    return .{ .handle = client_fd, .address = address.* };
}

fn wait_until(s: *sim.SimIo, deadline: u64) Io.Cancelable!void {
    while (s.now_ns < deadline) {
        if (s.block(.none, deadline, true) == .canceled) {
            s.current_task().cancel_requested = false;
            return error.Canceled;
        }
    }
}

fn close(u: ?*anyopaque, sockets: []const net.Socket) void {
    const s = sim_of(u);
    const n = &s.net;
    for (sockets) |socket| {
        var kv = n.sockets.fetchSwapRemove(socket.handle) orelse continue;
        switch (kv.value) {
            .stream => |st| fin_to(s, st.peer, st.last_sent_ns),
            .listener => |l| for (l.backlog.items) |b| n.reset_peer(s, b.fd),
        }
        n.free_socket(&kv.value);
    }
}

/// The peer of a closed or send-shut-down end sees EOF after the data that
/// was already on its way.
fn fin_to(s: *sim.SimIo, peer_fd: i32, last_sent_ns: u64) void {
    const peer = s.net.stream_of(peer_fd) orelse return;
    const r = s.random();
    peer.fin_ns = @min(peer.fin_ns, @max(last_sent_ns, s.now_ns + s.net.latency(r)));
}

fn shutdown(u: ?*anyopaque, handle: net.Socket.Handle, how: net.ShutdownHow) net.ShutdownError!void {
    const s = sim_of(u);
    const st = s.net.stream_of(handle) orelse return error.SocketUnconnected;
    if (how != .send) {
        st.recv_shutdown = true;
        s.wake_io(@intCast(handle));
    }
    if (how != .recv and !st.send_shutdown) {
        st.send_shutdown = true;
        fin_to(s, st.peer, st.last_sent_ns);
    }
}

fn lookup(_: ?*anyopaque, _: net.HostName, _: *Io.Queue(net.HostName.LookupResult), _: net.HostName.LookupOptions) net.HostName.LookupError!void {
    // Members are addressed by IP; a name lookup would be a real DNS query.
    return error.UnknownHostName;
}

/// `operate`'s `net_read`: whatever has arrived, possibly less than asked.
pub fn read(s: *sim.SimIo, fd: i32, data: [][]u8) (Io.Operation.NetRead.Error || Io.Cancelable)!net.Stream.ReadResult {
    while (true) {
        const st = s.net.stream_of(fd) orelse return error.SocketUnconnected;
        if (st.reset) return error.ConnectionResetByPeer;
        if (st.recv_shutdown) return .{ .data_len = 0 };
        if (st.inbox.items.len > 0 and !st.inbox.items[0].held and st.inbox.items[0].deliver_ns <= s.now_ns) {
            return .{ .data_len = take(s, st, data) };
        }
        if (st.inbox.items.len == 0 and st.fin_ns <= s.now_ns) return .{ .data_len = 0 };
        if (s.block(.{ .io = @intCast(fd) }, null, true) == .canceled) {
            s.current_task().cancel_requested = false;
            return error.Canceled;
        }
    }
}

/// Copy at most a random share of the first ready segment: short reads are
/// legal and a reader that assumes otherwise is a bug worth finding.
fn take(s: *sim.SimIo, st: *Stream, data: [][]u8) usize {
    const seg = st.inbox.items[0];
    const left = seg.bytes[st.consumed..];
    var room: usize = 0;
    for (data) |d| room += d.len;
    const r = s.random();
    const want = @min(room, if (r.uintLessThan(u8, 4) == 0) r.intRangeAtMost(usize, 1, left.len) else left.len);
    var copied: usize = 0;
    for (data) |d| {
        if (copied == want) break;
        const k = @min(d.len, want - copied);
        @memcpy(d[0..k], left[copied..][0..k]);
        copied += k;
    }
    st.consumed += copied;
    if (st.consumed == seg.bytes.len) {
        s.net.gpa.free(seg.bytes);
        _ = st.inbox.orderedRemove(0);
        st.consumed = 0;
    }
    return copied;
}

/// `operate`'s `net_write`: queued toward the peer whole, delivered later.
pub fn write(
    s: *sim.SimIo,
    fd: i32,
    header: []const u8,
    data: []const []const u8,
    splat: usize,
) Io.Operation.NetWrite.Error!usize {
    const n = &s.net;
    const st = n.stream_of(fd) orelse return error.SocketUnconnected;
    if (st.reset) return error.ConnectionResetByPeer;
    if (st.send_shutdown) return error.ConnectionResetByPeer;
    const peer = n.stream_of(st.peer) orelse return error.ConnectionResetByPeer;
    if (peer.reset) return error.ConnectionResetByPeer;
    var total: usize = header.len;
    for (data, 0..) |d, i| total += d.len * (if (i == data.len - 1) splat else 1);
    if (total == 0) return 0;
    const bytes = n.gpa.alloc(u8, total) catch return error.SystemResources;
    var at: usize = 0;
    @memcpy(bytes[0..header.len], header);
    at += header.len;
    for (data, 0..) |d, i| {
        for (0..(if (i == data.len - 1) splat else 1)) |_| {
            @memcpy(bytes[at..][0..d.len], d);
            at += d.len;
        }
    }
    const held = n.is_cut(st.machine, peer.machine) and n.partition_mode == .blackhole;
    const due = @max(st.last_sent_ns, s.now_ns + n.latency(s.random()));
    if (!held) st.last_sent_ns = due;
    if (!held) n.sent_bytes[Net.index(st.machine)][Net.index(peer.machine)] += total;
    peer.inbox.append(n.gpa, .{ .deliver_ns = if (held) never else due, .bytes = bytes, .held = held }) catch {
        n.gpa.free(bytes);
        return error.SystemResources;
    };
    return total;
}

pub fn owns(s: *sim.SimIo, fd: i32) bool {
    return s.net.sockets.contains(fd);
}
