//! The cluster VOPR: whole replica sets of MultiforaDB members in one process,
//! on the deterministic Io in `sim_io.zig`, under crashes, partitions and a
//! lossy disk. Modeled on TigerBeetle's simulator, applied to this database's
//! Raft.
//!
//! Every member runs the production code path (`repl_node.Node.init`, then
//! `server.Server.serve`) and reaches its peers over the simulated network.
//! Clients are tasks on the harness machine speaking the wire protocol. One
//! seed decides the configuration (swarm testing), every interleaving, every
//! latency and every fault, so a failing seed replays exactly.
//!
//! What is checked:
//!   * no acknowledged write is lost: a `w: majority` write that was answered
//!     `ok` is what a key holds unless a later write replaced it, on every
//!     member, after everything has healed;
//!   * a linearizable read sees the last acknowledged write (or a later one
//!     whose fate the client never learned);
//!   * election safety: never two leaders in one term;
//!   * convergence and liveness: once faults stop, a primary is elected, a
//!     write to every member succeeds, and every member holds the same data.
//!
//! Run: zig build vopr-cluster [-- --seed N --verbose]

const std = @import("std");
const mongo = @import("lib.zig");
const sim = @import("sim_io.zig");
const bson = mongo.bson;
const repl_node = mongo.repl_node;
const repl_peer = mongo.repl_peer;

// The seams this build root opens (src/pager.zig, src/repl_peer.zig,
// src/server.zig): no mmap, a smaller in-memory image, no OS sockets.
pub const multifora_simulated_io = true;
pub const multifora_pager_backing = .buffer;
pub const multifora_reserve_bytes: usize = 64 << 20;

pub const std_options: std.Options = .{
    .log_level = .debug,
    .logFn = log_fn,
};

const set_name = "vopr";
const key: mongo.repl_meta.Key = @splat(0x5A);
const port_base: u16 = 27100;
const members_max = 5;
const clients_max = 4;
const keys_per_client_max = 8;

const Exit = enum(u8) { pass = 0, correctness = 1, liveness = 3, nondeterminism = 4, cli = 64 };

// ---------------------------------------------------------------------------
// Logging: every line, stamped with the machine and the virtual time, into a
// ring that a failure prints. `--verbose` prints as it goes.
// ---------------------------------------------------------------------------

var log_sim: ?*sim.SimIo = null;
var log_verbose = false;
var log_ring: [200][256]u8 = undefined;
var log_lens: [200]usize = @splat(0);
var log_next: usize = 0;

fn log_fn(
    comptime level: std.log.Level,
    comptime scope: @EnumLiteral(),
    comptime format: []const u8,
    args: anytype,
) void {
    _ = scope;
    if (@backingInt(level) > @backingInt(std.log.Level.info)) return;
    const s = log_sim orelse return;
    const slot = &log_ring[log_next % log_ring.len];
    const machine = s.current_machine();
    const line = std.fmt.bufPrint(slot, "{d:>10.3}ms m{d} {s}: " ++ format, .{
        @as(f64, @floatFromInt(s.now_ns)) / 1e6,
        if (machine == sim.machine_harness) @as(i32, -1) else machine,
        @tagName(level),
    } ++ args) catch slot[0..slot.len];
    log_lens[log_next % log_ring.len] = line.len;
    log_next += 1;
    if (log_verbose) std.debug.print("{s}\n", .{line});
}

fn dump_log() void {
    const n = @min(log_next, log_ring.len);
    std.debug.print("last {d} log lines:\n", .{n});
    for (0..n) |i| {
        const at = (log_next - n + i) % log_ring.len;
        std.debug.print("  {s}\n", .{log_ring[at][0..log_lens[at]]});
    }
}

// ---------------------------------------------------------------------------
// `--viz FILE`: the run as a page (tests/sim/viz.html with the trace inside).
// A frame samples every member after each harness step; this is sound for the
// reason `check_leaders` gives. Events are what the harness and its clients
// did. It only reads the simulation and draws no randomness, so a seed's run is
// the same with or without it.
// ---------------------------------------------------------------------------

const viz_page = @embedFile("viz.html");
const viz_marker = "\"__TRACE__\"";

const Trace = struct {
    gpa: std.mem.Allocator,
    frames: std.ArrayListUnmanaged(u8) = .empty,
    events: std.ArrayListUnmanaged(u8) = .empty,

    fn event(
        self: *Trace,
        now_ns: u64,
        comptime kind: []const u8,
        comptime fmt: []const u8,
        args: anytype,
    ) void {
        const head = .{ comma(self.events), now_ns / std.time.ns_per_us };
        self.events.print(self.gpa, "{s}[{d},\"" ++ kind ++ "\"" ++ fmt ++ "]", head ++ args) catch
            @panic("vopr: out of memory");
    }

    /// `[t_us, [[state, term, commit, tail] per member], [[from, to, bytes]]]`,
    /// state 0 down, 1 booting, 2 follower, 3 candidate, 4 leader; machine
    /// `members` in the traffic list is the harness, i.e. the clients.
    fn frame(self: *Trace, h: *Harness) !void {
        const out = &self.frames;
        const n = h.options.members;
        try out.print(self.gpa, "{s}[{d},[", .{ comma(out.*), h.sim.now_ns / std.time.ns_per_us });
        for (h.members[0..n], 0..) |m, i| {
            const state: u8, const term, const commit, const tail = if (m.node) |node| .{
                switch (node.role) {
                    .uninitialized => 1,
                    .follower => 2,
                    .candidate => 3,
                    .leader => 4,
                },
                node.term,
                node.commit_index,
                node.tail.position.index,
            } else .{ @intFromBool(m.up), 0, 0, 0 };
            const sep = if (i == 0) "" else ",";
            try out.print(self.gpa, "{s}[{d},{d},{d},{d}]", .{ sep, state, term, commit, tail });
        }
        try out.appendSlice(self.gpa, "],[");
        var sep: []const u8 = "";
        for (0..n + 1) |a| for (0..n + 1) |b| {
            if (a == b) continue;
            const from: sim.MachineId = if (a == n) sim.machine_harness else @intCast(a);
            const to: sim.MachineId = if (b == n) sim.machine_harness else @intCast(b);
            const bytes = h.sim.net.take_sent(from, to);
            if (bytes == 0) continue;
            try out.print(self.gpa, "{s}[{d},{d},{d}]", .{ sep, a, b, bytes });
            sep = ",";
        };
        try out.appendSlice(self.gpa, "]]");
    }

    fn write(
        self: *Trace,
        io: std.Io,
        path: []const u8,
        seed: u64,
        h: *const Harness,
        result: *const Result,
    ) !void {
        const gpa = self.gpa;
        var json: std.ArrayListUnmanaged(u8) = .empty;
        defer json.deinit(gpa);
        const o = h.options;
        try json.print(gpa, "{{\"seed\":\"{d}\",\"options\":{{", .{seed});
        try json.print(gpa, "\"members\":{d},\"clients\":{d},", .{ o.members, o.clients });
        try json.print(gpa, "\"election_timeout_ms\":{d},", .{o.election_timeout_ms});
        try json.print(gpa, "\"heartbeat_interval_ms\":{d},", .{o.heartbeat_interval_ms});
        try json.print(gpa, "\"partition_mode\":\"{s}\",", .{@tagName(o.partition_mode)});
        try json.print(gpa, "\"crash_probability\":{d},", .{o.crash_probability});
        try json.print(gpa, "\"partition_probability\":{d},", .{o.partition_probability});
        try json.print(gpa, "\"latency_us_max\":{d},", .{o.latency_ns_max / 1000});
        try json.print(gpa, "\"pad_bytes_max\":{d}}},\"frames\":[", .{o.pad_bytes_max});
        try json.appendSlice(gpa, self.frames.items);
        try json.appendSlice(gpa, "],\"events\":[");
        try json.appendSlice(gpa, self.events.items);
        const code: u8 = if (result.failure) |f| @backingInt(f.code) else 0;
        try json.print(gpa, "],\"result\":{{\"code\":{d},\"message\":", .{code});
        try json_string(gpa, &json, if (result.failure) |f| f.message else "PASSED");
        try json.appendSlice(gpa, ",\"stats\":");
        try json_string(gpa, &json, result.stats_line[0..result.stats_len]);
        try json.appendSlice(gpa, "}}");

        const at = std.mem.indexOf(u8, viz_page, viz_marker).?;
        const rest = viz_page[at + viz_marker.len ..];
        const file = try std.Io.Dir.cwd().createFile(io, path, .{});
        defer file.close(io);
        try file.writePositionalAll(io, viz_page[0..at], 0);
        try file.writePositionalAll(io, json.items, at);
        try file.writePositionalAll(io, rest, at + json.items.len);
    }

    fn comma(list: std.ArrayListUnmanaged(u8)) []const u8 {
        return if (list.items.len == 0) "" else ",";
    }
};

/// A JSON string that is also safe inside the page's <script>.
fn json_string(gpa: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), s: []const u8) !void {
    try out.append(gpa, '"');
    for (s) |c| {
        if (c == '"' or c == '\\' or c == '<' or c < 0x20) {
            try out.print(gpa, "\\u{x:0>4}", .{c});
        } else try out.append(gpa, c);
    }
    try out.append(gpa, '"');
}

// ---------------------------------------------------------------------------
// Swarm options.
// ---------------------------------------------------------------------------

const Options = struct {
    members: u8,
    clients: u8,
    keys_per_client: u8,
    ops_per_client: u32,
    election_timeout_ms: i64,
    heartbeat_interval_ms: i64,
    latency_ns_min: u64,
    latency_ns_max: u64,
    partition_mode: sim.PartitionMode,
    persist_probability: f64,
    torn_probability: f64,
    /// Per harness step (100 ms of virtual time).
    crash_probability: f64,
    partition_probability: f64,
    fault_ms_max: u64,
    read_probability: f64,
    /// Padding per written value, up to this many bytes, with the snapshot
    /// threshold at its minimum: 0 leaves journal compaction (and the
    /// snapshot transfer a lagging member then needs) out of the run.
    pad_bytes_max: u32,
    /// A client's pause before each op. Without it a workload ends within one
    /// second of virtual time, before most faults (or a snapshot) can happen.
    think_ms_max: u32,
};

fn swarm(r: std.Random, cli: *const Cli) Options {
    const latency_min = r.intRangeAtMost(u64, 20_000, 1_000_000);
    const election = r.intRangeAtMost(i64, 1_000, 4_000);
    return .{
        .members = cli.members orelse if (r.boolean()) 3 else 5,
        .clients = r.intRangeAtMost(u8, 1, clients_max),
        .keys_per_client = r.intRangeAtMost(u8, 1, keys_per_client_max),
        .ops_per_client = cli.ops orelse r.intRangeAtMost(u32, 20, 120),
        .election_timeout_ms = election,
        .heartbeat_interval_ms = r.intRangeAtMost(i64, 100, @divTrunc(election, 3)),
        .latency_ns_min = latency_min,
        .latency_ns_max = latency_min + r.intRangeAtMost(u64, 0, 20_000_000),
        .partition_mode = if (r.boolean()) .reset else .blackhole,
        .persist_probability = ([_]f64{ 0, 0.5, 0.9, 1 })[r.uintLessThan(usize, 4)],
        .torn_probability = ([_]f64{ 0, 0.1, 0.5 })[r.uintLessThan(usize, 3)],
        .crash_probability = if (cli.no_faults) 0 else ([_]f64{ 0, 0.005, 0.02, 0.05 })[r.uintLessThan(usize, 4)],
        .partition_probability = if (cli.no_faults) 0 else ([_]f64{ 0, 0.005, 0.02, 0.05 })[r.uintLessThan(usize, 4)],
        .fault_ms_max = r.intRangeAtMost(u64, 1_000, 15_000),
        .read_probability = ([_]f64{ 0, 0.2, 0.5 })[r.uintLessThan(usize, 3)],
        .pad_bytes_max = if (r.boolean()) 0 else r.intRangeAtMost(u32, 8 * 1024, pad.len),
        .think_ms_max = ([_]u32{ 0, 20, 100 })[r.uintLessThan(usize, 3)],
    };
}

// ---------------------------------------------------------------------------
// Memory per machine: a crash frees everything the machine allocated.
// ---------------------------------------------------------------------------

const Tracking = struct {
    live: std.AutoArrayHashMapUnmanaged(usize, struct { len: usize, alignment: std.mem.Alignment }) = .empty,

    const backing = std.heap.smp_allocator;
    const meta = std.heap.smp_allocator;

    fn allocator(self: *Tracking) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const self: *Tracking = @ptrCast(@alignCast(ctx));
        const p = backing.rawAlloc(len, alignment, ret) orelse return null;
        self.live.put(meta, @intFromPtr(p), .{ .len = len, .alignment = alignment }) catch {
            backing.rawFree(p[0..len], alignment, ret);
            return null;
        };
        return p;
    }

    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) bool {
        const self: *Tracking = @ptrCast(@alignCast(ctx));
        if (!backing.rawResize(memory, alignment, new_len, ret)) return false;
        self.live.getPtr(@intFromPtr(memory.ptr)).?.len = new_len;
        return true;
    }

    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) ?[*]u8 {
        const self: *Tracking = @ptrCast(@alignCast(ctx));
        const p = backing.rawRemap(memory, alignment, new_len, ret) orelse return null;
        _ = self.live.swapRemove(@intFromPtr(memory.ptr));
        self.live.put(meta, @intFromPtr(p), .{ .len = new_len, .alignment = alignment }) catch
            @panic("vopr: out of memory");
        return p;
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret: usize) void {
        const self: *Tracking = @ptrCast(@alignCast(ctx));
        _ = self.live.swapRemove(@intFromPtr(memory.ptr));
        backing.rawFree(memory, alignment, ret);
    }

    fn free_all(self: *Tracking) void {
        for (self.live.keys(), self.live.values()) |p, a| {
            const ptr: [*]u8 = @ptrFromInt(p);
            backing.rawFree(ptr[0..a.len], a.alignment, @returnAddress());
        }
        self.live.clearAndFree(meta);
    }
};

// ---------------------------------------------------------------------------
// Members.
// ---------------------------------------------------------------------------

const Member = struct {
    index: u8,
    host: []const u8,
    path: []const u8,
    port: u16,
    tracking: Tracking = .{},
    up: bool = false,
    /// Valid while `up` and the boot task got that far; read only off-task.
    node: ?*repl_node.Node = null,
    /// Virtual time at which a crashed member restarts.
    restart_ns: u64 = 0,
    crashes: u32 = 0,
};

fn member_main(h: *Harness, i: u8) !void {
    const m = &h.members[i];
    const gpa = m.tracking.allocator();
    const io = h.sim.io();
    const engine = try gpa.create(mongo.db.Engine);
    const node = try repl_node.Node.init(gpa, io, .{
        .db_path = m.path,
        .set_name = set_name,
        .key = key,
        .me = m.host,
        .snapshot_policy = if (h.options.pad_bytes_max == 0) .{} else .{
            .threshold_bytes = mongo.repl_snapshot_policy.bytes_min,
        },
    }, engine);
    const server = try gpa.create(mongo.server.Server);
    server.* = .{
        .gpa = gpa,
        .port = m.port,
        .bind_ip = "127.0.0.1",
        .oid_gen = bson.ObjectIdGen.init(io),
        .connection_counter = .init(1),
        .engine = engine,
        .start_time = std.Io.Timestamp.now(io, .real),
        .ttl_sweep_secs = 0,
        .cursor_sweep_secs = 0,
        .repl_set = set_name,
        .handshake_timeout_ms = 0,
        .node = node,
    };
    m.node = node;
    try server.serve(io, false);
}

// ---------------------------------------------------------------------------
// The model: per key, every write this run issued and what became of it.
// ---------------------------------------------------------------------------

const Outcome = enum { acked, unknown, failed };

const Write = struct {
    /// Null deletes the key.
    value: ?i64,
    outcome: Outcome,
};

const History = struct {
    writes: std.ArrayListUnmanaged(Write) = .empty,

    /// What the key may hold now: the last acknowledged write, or any later
    /// write whose outcome the client never learned.
    fn allows(self: *const History, value: ?i64) bool {
        var last_acked: ?usize = null;
        for (self.writes.items, 0..) |w, i| {
            if (w.outcome == .acked) last_acked = i;
        }
        const base: ?i64 = if (last_acked) |i| self.writes.items[i].value else null;
        if (base == value) return true;
        const from = if (last_acked) |i| i + 1 else 0;
        for (self.writes.items[from..]) |w| {
            if (w.outcome == .unknown and w.value == value) return true;
        }
        return false;
    }
};

// ---------------------------------------------------------------------------
// The harness.
// ---------------------------------------------------------------------------

const Harness = struct {
    gpa: std.mem.Allocator,
    sim: *sim.SimIo,
    options: Options,
    workload: std.Random.DefaultPrng,
    faults: std.Random.DefaultPrng,
    members: [members_max]Member,
    histories: [clients_max * keys_per_client_max]History = @splat(.{}),
    next_value: i64 = 1,
    initiated: bool = false,
    clients_done: u8 = 0,
    /// Faults have stopped; the set must converge.
    liveness: bool = false,
    sessions: std.ArrayListUnmanaged(*Session) = .empty,
    final_done: bool = false,
    failure: ?Failure = null,
    /// The leader seen in each term: two in one term breaks election safety.
    leaders: std.AutoArrayHashMapUnmanaged(u64, u8) = .empty,
    trace: ?*Trace = null,
    stats: struct { acked: u32 = 0, unknown: u32 = 0, failed: u32 = 0, reads: u32 = 0, crashes: u32 = 0, partitions: u32 = 0 } = .{},

    const Failure = struct { code: Exit, message: []const u8 };

    fn fail(self: *Harness, code: Exit, comptime fmt: []const u8, args: anytype) void {
        if (self.failure != null) return;
        const message = std.fmt.allocPrint(self.gpa, fmt, args) catch "out of memory";
        self.failure = .{ .code = code, .message = message };
    }

    fn keys(self: *const Harness) usize {
        return @as(usize, self.options.clients) * self.options.keys_per_client;
    }

    // -- members ------------------------------------------------------------

    fn start(self: *Harness, i: u8) !void {
        const m = &self.members[i];
        m.up = true;
        try self.sim.spawn(i, member_main, .{ self, i });
        if (self.trace) |t| t.event(self.sim.now_ns, "up", ",{d}", .{i});
    }

    fn crash(self: *Harness, i: u8) void {
        const m = &self.members[i];
        if (!m.up) return;
        self.sim.crash(i);
        m.tracking.free_all();
        m.node = null;
        m.up = false;
        m.crashes += 1;
        self.stats.crashes += 1;
        const r = self.faults.random();
        m.restart_ns = self.sim.now_ns + r.intRangeAtMost(u64, 200, self.options.fault_ms_max) * std.time.ns_per_ms;
        std.log.info("vopr: crashed member {d}", .{i});
        if (self.trace) |t| t.event(self.sim.now_ns, "crash", ",{d}", .{i});
    }

    /// One fault decision per step: crash or restart a member, cut or heal
    /// the network. Faults stop for the liveness phase.
    fn inject(self: *Harness, heal_ns: *u64) !void {
        const r = self.faults.random();
        const n = self.options.members;
        for (self.members[0..n], 0..) |*m, i| {
            if (!m.up and self.sim.now_ns >= m.restart_ns) try self.start(@intCast(i));
        }
        if (r.float(f64) < self.options.crash_probability) self.crash(r.uintLessThan(u8, n));
        if (heal_ns.* != 0 and self.sim.now_ns >= heal_ns.*) {
            self.sim.net.heal(self.sim);
            heal_ns.* = 0;
            if (self.trace) |t| t.event(self.sim.now_ns, "heal", "", .{});
        }
        if (heal_ns.* == 0 and r.float(f64) < self.options.partition_probability) {
            // Cut one member off, or split the set in two.
            const lone = r.uintLessThan(u8, n);
            const split = r.boolean();
            for (0..n) |a| for (0..n) |b| {
                if (a >= b) continue;
                const side_a = if (split) a < n / 2 else a == lone;
                const side_b = if (split) b < n / 2 else b == lone;
                if (side_a != side_b) self.sim.net.partition(self.sim, @intCast(a), @intCast(b));
            };
            heal_ns.* = self.sim.now_ns + r.intRangeAtMost(u64, 200, self.options.fault_ms_max) * std.time.ns_per_ms;
            self.stats.partitions += 1;
            std.log.info("vopr: partition ({s})", .{if (split) "split" else "isolate one"});
            // The cut as the side each member is on: the viz draws the links between sides.
            var sides: [members_max]u8 = @splat('0');
            for (sides[0..n], 0..) |*side, a| {
                const near = if (split) a < n / 2 else a == lone;
                side.* = if (near) '1' else '0';
            }
            if (self.trace) |t| t.event(self.sim.now_ns, "cut", ",\"{s}\",\"{s}\"", .{
                sides[0..n], @tagName(self.options.partition_mode),
            });
        }
    }

    /// Election safety, read directly from each live member between task
    /// switches. Sound because a member never blocks while holding its Raft
    /// mutex, so between switches its role and term are consistent.
    fn check_leaders(self: *Harness) void {
        for (self.members[0..self.options.members], 0..) |m, i| {
            const node = m.node orelse continue;
            if (node.role != .leader) continue;
            const seen = self.leaders.getOrPut(self.gpa, node.term) catch @panic("vopr: out of memory");
            if (!seen.found_existing) {
                seen.value_ptr.* = @intCast(i);
            } else if (seen.value_ptr.* != i) {
                self.fail(.correctness, "two leaders in term {d}: members {d} and {d}", .{
                    node.term, seen.value_ptr.*, i,
                });
            }
        }
    }

    fn step(self: *Harness, dt_ns: u64) void {
        const until = self.sim.now_ns + dt_ns;
        switch (self.sim.run_until(until, self, checked)) {
            .idle => self.sim.now_ns = until,
            .limit, .done => {},
        }
    }

    /// After every task switch: a leader that lasts one switch still counts.
    fn checked(self: *Harness) bool {
        self.check_leaders();
        return self.failure != null;
    }
};

// ---------------------------------------------------------------------------
// Clients: tasks on the harness machine, speaking the wire protocol.
// ---------------------------------------------------------------------------

const Session = struct {
    h: *Harness,
    clients: [members_max]*repl_peer.Client,
    primary: u8 = 0,
    arena: std.heap.ArenaAllocator,

    fn init(h: *Harness) !*Session {
        const s = try h.gpa.create(Session);
        s.* = .{ .h = h, .clients = undefined, .arena = .init(h.gpa) };
        try h.sessions.append(h.gpa, s);
        for (h.members[0..h.options.members], 0..) |m, i| {
            const c = try h.gpa.create(repl_peer.Client);
            c.* = repl_peer.Client.init(h.gpa, h.sim.io(), m.host, &key, set_name);
            s.clients[i] = c;
        }
        return s;
    }

    fn call(self: *Session, member: u8, body: []const bson.Pair, timeout_ms: i64) !bson.Document {
        return self.clients[member].call(self.arena.allocator(), body, timeout_ms);
    }

    /// Ask every member until one says it is the writable primary.
    fn find_primary(self: *Session) !void {
        const io = self.h.sim.io();
        for (0..200) |_| {
            for (0..self.h.options.members) |i| {
                const reply = self.call(@intCast(i), &.{
                    .{ .key = "hello", .value = .{ .int32 = 1 } },
                    .{ .key = "$db", .value = .{ .string = "admin" } },
                }, 1_000) catch continue;
                const w = reply.get("isWritablePrimary") orelse continue;
                if (w == .bool and w.bool) {
                    self.primary = @intCast(i);
                    return;
                }
            }
            try io.sleep(.fromMilliseconds(100), .awake);
        }
        return error.NoPrimary;
    }
};

fn ok_of(reply: bson.Document) bool {
    const ok = reply.get("ok") orelse return false;
    return ok.is_number() and ok.as_f128() == 1;
}

fn code_of(reply: bson.Document) i64 {
    const c = reply.get("code") orelse return 0;
    return if (c.is_number()) @intFromFloat(c.as_f128()) else 0;
}

/// What a write's reply says about whether it happened.
fn classify(reply: bson.Document) Outcome {
    if (ok_of(reply)) {
        if (reply.get("writeConcernError") != null or reply.get("writeErrors") != null) return .unknown;
        return .acked;
    }
    // NotWritablePrimary is answered before anything runs: certainly not done.
    return if (code_of(reply) == 10107) .failed else .unknown;
}

fn write_concern() bson.Value {
    return .{ .doc = &.{
        .{ .key = "w", .value = .{ .string = "majority" } },
        .{ .key = "wtimeout", .value = .{ .int32 = 4_000 } },
    } };
}

/// Letters from a fixed seed: a repeated byte would compress to nothing in
/// the journal and never reach the snapshot threshold.
const pad: [64 * 1024]u8 = blk: {
    @setEvalBranchQuota(1_000_000);
    var bytes: [64 * 1024]u8 = undefined;
    var x: u32 = 0x9E3779B9;
    for (&bytes) |*byte| {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        byte.* = 'a' + @as(u8, @intCast(x % 26));
    }
    break :blk bytes;
};

fn do_write(s: *Session, k: i64, value: ?i64, pad_bytes: u32) Outcome {
    const q = [_]bson.Pair{.{ .key = "_id", .value = .{ .int64 = k } }};
    const set = [_]bson.Pair{
        .{ .key = "v", .value = .{ .int64 = value orelse 0 } },
        .{ .key = "pad", .value = .{ .string = pad[0..pad_bytes] } },
    };
    const u = [_]bson.Pair{.{ .key = "$set", .value = .{ .doc = &set } }};
    const update = [_]bson.Pair{
        .{ .key = "q", .value = .{ .doc = &q } },
        .{ .key = "u", .value = .{ .doc = &u } },
        .{ .key = "upsert", .value = .{ .bool = true } },
    };
    const delete = [_]bson.Pair{
        .{ .key = "q", .value = .{ .doc = &q } },
        .{ .key = "limit", .value = .{ .int32 = 1 } },
    };
    const statements = [_]bson.Value{.{ .doc = if (value != null) &update else &delete }};
    const body = [_]bson.Pair{
        .{ .key = if (value != null) "update" else "delete", .value = .{ .string = "kv" } },
        .{ .key = if (value != null) "updates" else "deletes", .value = .{ .array = &statements } },
        .{ .key = "writeConcern", .value = write_concern() },
        .{ .key = "$db", .value = .{ .string = "vopr" } },
    };
    const reply = s.call(s.primary, &body, 6_000) catch return .unknown;
    return classify(reply);
}

/// A linearizable read of `k` on the primary; null when the read failed.
fn do_read(s: *Session, k: i64) ?struct { value: ?i64 } {
    const filter = [_]bson.Pair{.{ .key = "_id", .value = .{ .int64 = k } }};
    const concern = [_]bson.Pair{.{ .key = "level", .value = .{ .string = "linearizable" } }};
    const body = [_]bson.Pair{
        .{ .key = "find", .value = .{ .string = "kv" } },
        .{ .key = "filter", .value = .{ .doc = &filter } },
        .{ .key = "readConcern", .value = .{ .doc = &concern } },
        .{ .key = "maxTimeMS", .value = .{ .int32 = 4_000 } },
        .{ .key = "$db", .value = .{ .string = "vopr" } },
    };
    const reply = s.call(s.primary, &body, 6_000) catch return null;
    if (!ok_of(reply)) return null;
    const batch = first_batch(reply) orelse return null;
    if (batch.len == 0) return .{ .value = null };
    return .{ .value = value_of(batch[0]) };
}

fn first_batch(reply: bson.Document) ?[]const bson.Value {
    const cursor = reply.get("cursor") orelse return null;
    if (cursor != .doc) return null;
    const batch = bson.get_pair(cursor.doc, "firstBatch") orelse return null;
    return if (batch == .array) batch.array else null;
}

fn value_of(doc: bson.Value) ?i64 {
    if (doc != .doc) return null;
    const v = bson.get_pair(doc.doc, "v") orelse return null;
    return if (v.is_number()) @intFromFloat(v.as_f128()) else null;
}

fn id_of(doc: bson.Value) ?i64 {
    if (doc != .doc) return null;
    const v = bson.get_pair(doc.doc, "_id") orelse return null;
    return if (v.is_number()) @intFromFloat(v.as_f128()) else null;
}

fn client_main(h: *Harness, c: u8) !void {
    const io = h.sim.io();
    const s = try Session.init(h);
    const r = h.workload.random();
    defer h.clients_done += 1;
    while (!h.initiated) try io.sleep(.fromMilliseconds(50), .awake);
    s.find_primary() catch {};
    for (0..h.options.ops_per_client) |_| {
        _ = s.arena.reset(.retain_capacity);
        if (h.options.think_ms_max > 0) try io.sleep(.fromMilliseconds(r.uintAtMost(u32, h.options.think_ms_max)), .awake);
        const slot = @as(usize, c) * h.options.keys_per_client + r.uintLessThan(usize, h.options.keys_per_client);
        const k: i64 = @intCast(slot);
        if (r.float(f64) < h.options.read_probability) {
            const got = do_read(s, k) orelse {
                s.find_primary() catch {};
                continue;
            };
            h.stats.reads += 1;
            if (h.trace) |t| {
                t.event(h.sim.now_ns, "read", ",{d},{d},{d},{?d}", .{ c, s.primary, k, got.value });
            }
            if (!h.histories[slot].allows(got.value)) {
                h.fail(.correctness, "linearizable read of key {d} returned {?d}, which no write left there", .{ k, got.value });
            }
            continue;
        }
        const value: ?i64 = if (r.uintLessThan(u8, 5) == 0) null else h.next_value;
        h.next_value += 1;
        const pad_bytes = if (h.options.pad_bytes_max == 0) 0 else r.uintAtMost(u32, h.options.pad_bytes_max);
        const outcome = do_write(s, k, value, pad_bytes);
        try h.histories[slot].writes.append(h.gpa, .{ .value = value, .outcome = outcome });
        if (h.trace) |t| t.event(h.sim.now_ns, "write", ",{d},{d},{d},{?d},\"{s}\"", .{
            c, s.primary, k, value, @tagName(outcome),
        });
        switch (outcome) {
            .acked => h.stats.acked += 1,
            .unknown => h.stats.unknown += 1,
            .failed => h.stats.failed += 1,
        }
        if (outcome != .acked) s.find_primary() catch {};
    }
}

/// Every call a client makes is bounded by a deadline the peer client
/// publishes; this is the timer that enforces it, as a member's own does.
fn watchdog_main(h: *Harness) !void {
    const io = h.sim.io();
    while (true) {
        try io.sleep(.fromMilliseconds(50), .awake);
        const now = std.Io.Timestamp.now(io, .real).toMilliseconds();
        for (h.sessions.items) |s| {
            for (s.clients[0..h.options.members]) |c| c.expire(now);
        }
    }
}

/// mongod's AlreadyInitialized.
const already_initialized: i64 = 23;

/// Whether member 0's `replSetGetConfig`, which reports the config the
/// member adopted, carries every field of `config` unchanged.
fn config_adopted(s: *Session, config: []const bson.Pair) bool {
    const body = [_]bson.Pair{
        .{ .key = "replSetGetConfig", .value = .{ .int32 = 1 } },
        .{ .key = "$db", .value = .{ .string = "admin" } },
    };
    const reply = s.call(0, &body, 10_000) catch return false;
    if (!ok_of(reply)) return false;
    const adopted = reply.get("config") orelse return false;
    if (adopted != .doc) return false;
    for (config) |pair| {
        const value = bson.get_pair(adopted.doc, pair.key) orelse return false;
        if (bson.compare(pair.value, value) != .eq) return false;
    }
    return true;
}

fn initiate_main(h: *Harness) !void {
    const io = h.sim.io();
    const s = try Session.init(h);
    var members: [members_max]bson.Value = undefined;
    for (h.members[0..h.options.members], 0..) |m, i| {
        const pairs = try h.gpa.alloc(bson.Pair, 2);
        pairs[0] = .{ .key = "_id", .value = .{ .int32 = @intCast(i) } };
        pairs[1] = .{ .key = "host", .value = .{ .string = m.host } };
        members[i] = .{ .doc = pairs };
    }
    const settings = [_]bson.Pair{
        .{ .key = "electionTimeoutMillis", .value = .{ .int64 = h.options.election_timeout_ms } },
        .{ .key = "heartbeatIntervalMillis", .value = .{ .int64 = h.options.heartbeat_interval_ms } },
    };
    const config = [_]bson.Pair{
        .{ .key = "_id", .value = .{ .string = set_name } },
        .{ .key = "members", .value = .{ .array = members[0..h.options.members] } },
        .{ .key = "settings", .value = .{ .doc = &settings } },
    };
    const body = [_]bson.Pair{
        .{ .key = "replSetInitiate", .value = .{ .doc = &config } },
        .{ .key = "$db", .value = .{ .string = "admin" } },
    };
    // A crash or a partition can lose the reply of an initiate that took. The
    // retry is then told AlreadyInitialized, which is the success it missed
    // only if member 0 has adopted this config: AlreadyInitialized reflects
    // the member's identity on disk, which exists before the config does.
    var reply_lost = false;
    while (true) {
        _ = s.arena.reset(.retain_capacity);
        const reply = s.call(0, &body, 10_000) catch {
            reply_lost = true;
            try io.sleep(.fromMilliseconds(200), .awake);
            continue;
        };
        if (ok_of(reply)) break;
        if (reply_lost and code_of(reply) == already_initialized and
            config_adopted(s, &config)) break;
        std.log.info("vopr: replSetInitiate answered code {d}", .{code_of(reply)});
        try io.sleep(.fromMilliseconds(200), .awake);
    }
    h.initiated = true;
}

// ---------------------------------------------------------------------------
// The liveness phase and the final check.
// ---------------------------------------------------------------------------

const barrier_key: i64 = -1;

/// A write every member must acknowledge, which shows the set is whole again.
fn barrier(s: *Session, marker: i64) bool {
    const q = [_]bson.Pair{.{ .key = "_id", .value = .{ .int64 = barrier_key } }};
    const set = [_]bson.Pair{.{ .key = "v", .value = .{ .int64 = marker } }};
    const u = [_]bson.Pair{.{ .key = "$set", .value = .{ .doc = &set } }};
    const statement = [_]bson.Pair{
        .{ .key = "q", .value = .{ .doc = &q } },
        .{ .key = "u", .value = .{ .doc = &u } },
        .{ .key = "upsert", .value = .{ .bool = true } },
    };
    const statements = [_]bson.Value{.{ .doc = &statement }};
    const concern = [_]bson.Pair{
        .{ .key = "w", .value = .{ .int32 = s.h.options.members } },
        .{ .key = "wtimeout", .value = .{ .int32 = 5_000 } },
    };
    const body = [_]bson.Pair{
        .{ .key = "update", .value = .{ .string = "kv" } },
        .{ .key = "updates", .value = .{ .array = &statements } },
        .{ .key = "writeConcern", .value = .{ .doc = &concern } },
        .{ .key = "$db", .value = .{ .string = "vopr" } },
    };
    const reply = s.call(s.primary, &body, 8_000) catch return false;
    return classify(reply) == .acked;
}

/// Every document on `member`, read as a secondary may be read.
fn read_all(s: *Session, member: u8) ?[]const bson.Value {
    const filter = [_]bson.Pair{};
    const pref = [_]bson.Pair{.{ .key = "mode", .value = .{ .string = "secondaryPreferred" } }};
    const body = [_]bson.Pair{
        .{ .key = "find", .value = .{ .string = "kv" } },
        .{ .key = "filter", .value = .{ .doc = &filter } },
        .{ .key = "batchSize", .value = .{ .int32 = 10_000 } },
        .{ .key = "$readPreference", .value = .{ .doc = &pref } },
        .{ .key = "$db", .value = .{ .string = "vopr" } },
    };
    const reply = s.call(member, &body, 5_000) catch return null;
    if (!ok_of(reply)) return null;
    return first_batch(reply);
}

fn final_main(h: *Harness) !void {
    const io = h.sim.io();
    defer h.final_done = true;
    while (h.clients_done < h.options.clients) try io.sleep(.fromMilliseconds(100), .awake);
    h.liveness = true;
    std.log.info("vopr: liveness phase: faults stop", .{});
    if (h.trace) |t| t.event(h.sim.now_ns, "live", "", .{});
    const s = try Session.init(h);
    const marker = h.next_value;
    var whole = false;
    for (0..90) |_| {
        _ = s.arena.reset(.retain_capacity);
        s.find_primary() catch {};
        if (barrier(s, marker)) {
            whole = true;
            break;
        }
        try io.sleep(.fromSeconds(1), .awake);
    }
    if (!whole) return h.fail(.liveness, "no write reached every member after faults stopped", .{});
    var first: ?[]const bson.Value = null;
    for (0..h.options.members) |i| {
        const docs = try settled(h, s, @intCast(i), marker) orelse
            return h.fail(.liveness, "member {d} never showed the write every member acknowledged", .{i});
        try check_member(h, @intCast(i), docs);
        if (first) |f| {
            if (!same_docs(f, docs)) return h.fail(.correctness, "member {d} diverges from member 0", .{i});
        } else first = docs;
    }
}

/// A member's documents once it shows the barrier, copied out of the arena.
fn settled(h: *Harness, s: *Session, member: u8, marker: i64) !?[]const bson.Value {
    const io = h.sim.io();
    for (0..60) |_| {
        _ = s.arena.reset(.retain_capacity);
        if (read_all(s, member)) |docs| {
            for (docs) |d| {
                if (id_of(d) == barrier_key and value_of(d) == marker) {
                    return try copy_docs(h.gpa, docs);
                }
            }
        }
        try io.sleep(.fromMilliseconds(500), .awake);
    }
    return null;
}

fn copy_docs(gpa: std.mem.Allocator, docs: []const bson.Value) ![]const bson.Value {
    const out = try gpa.alloc(bson.Value, docs.len);
    for (docs, out) |d, *o| o.* = try bson.copy_value(gpa, d);
    return out;
}

fn same_docs(a: []const bson.Value, b: []const bson.Value) bool {
    if (a.len != b.len) return false;
    outer: for (a) |x| {
        for (b) |y| {
            if (id_of(x) == id_of(y) and value_of(x) == value_of(y)) continue :outer;
        }
        return false;
    }
    return true;
}

/// Each key on this member holds what the model allows, and no key exists
/// that no client ever wrote.
fn check_member(h: *Harness, member: u8, docs: []const bson.Value) !void {
    for (0..h.keys()) |slot| {
        const k: i64 = @intCast(slot);
        var held: ?i64 = null;
        for (docs) |d| {
            if (id_of(d) == k) held = value_of(d);
        }
        if (!h.histories[slot].allows(held)) {
            const writes = h.histories[slot].writes.items;
            h.fail(.correctness, "member {d}: key {d} holds {?d}, but the model allows otherwise " ++
                "({d} writes, last {any})", .{ member, k, held, writes.len, if (writes.len > 0) writes[writes.len - 1] else null });
            return;
        }
    }
    for (docs) |d| {
        const k = id_of(d) orelse continue;
        if (k != barrier_key and (k < 0 or k >= h.keys())) h.fail(.correctness, "member {d}: stray key {d}", .{ member, k });
    }
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

const Cli = struct {
    seed: ?u64 = null,
    ops: ?u32 = null,
    members: ?u8 = null,
    verbose: bool = false,
    no_faults: bool = false,
    check_determinism: bool = false,
    viz: ?[]const u8 = null,
};

fn parse_args(init: std.process.Init) !Cli {
    var cli: Cli = .{};
    var it = std.process.Args.Iterator.init(init.minimal.args);
    defer it.deinit();
    _ = it.next();
    while (it.next()) |arg| {
        if (std.mem.eql(u8, arg, "--seed")) {
            cli.seed = std.fmt.parseInt(u64, it.next() orelse return error.Usage, 10) catch return error.Usage;
        } else if (std.mem.eql(u8, arg, "--ops")) {
            cli.ops = std.fmt.parseInt(u32, it.next() orelse return error.Usage, 10) catch return error.Usage;
        } else if (std.mem.eql(u8, arg, "--members")) {
            cli.members = std.fmt.parseInt(u8, it.next() orelse return error.Usage, 10) catch return error.Usage;
        } else if (std.mem.eql(u8, arg, "--verbose")) {
            cli.verbose = true;
        } else if (std.mem.eql(u8, arg, "--no-faults")) {
            cli.no_faults = true;
        } else if (std.mem.eql(u8, arg, "--check-determinism")) {
            cli.check_determinism = true;
        } else if (std.mem.eql(u8, arg, "--viz")) {
            cli.viz = it.next() orelse return error.Usage;
        } else return error.Usage;
    }
    if (cli.members) |n| if (n == 0 or n > members_max) return error.Usage;
    return cli;
}

const Result = struct { failure: ?Harness.Failure, digest: u64, stats_line: [256]u8, stats_len: usize };

/// `viz_io` (with `cli.viz`) records the run and writes the page there.
fn run(
    gpa: std.mem.Allocator,
    seed: u64,
    cli: *const Cli,
    print_options: bool,
    viz_io: ?std.Io,
) !Result {
    var simio: sim.SimIo = undefined;
    simio.init(gpa, .{ .seed = seed, .trace_blocks = cli.verbose });
    defer simio.deinit();
    log_sim = &simio;
    defer log_sim = null;
    log_next = 0;
    var root = std.Random.DefaultPrng.init(seed ^ 0x9E3779B97F4A7C15);
    const options = swarm(root.random(), cli);
    if (print_options) std.debug.print("options {any}\n", .{options});
    simio.net.latency_ns_min = options.latency_ns_min;
    simio.net.latency_ns_max = options.latency_ns_max;
    simio.net.partition_mode = options.partition_mode;
    simio.disk.persist_probability = options.persist_probability;
    simio.disk.torn_probability = options.torn_probability;

    var names: [members_max][3][32]u8 = undefined;
    var h: Harness = .{
        .gpa = gpa,
        .sim = &simio,
        .options = options,
        .workload = .init(root.random().int(u64)),
        .faults = .init(root.random().int(u64)),
        .members = undefined,
    };
    defer h.leaders.deinit(gpa);
    var trace: Trace = .{ .gpa = gpa };
    defer trace.frames.deinit(gpa);
    defer trace.events.deinit(gpa);
    if (viz_io != null) h.trace = &trace;
    for (0..options.members) |i| {
        const host = try std.fmt.bufPrint(&names[i][0], "127.0.0.1:{d}", .{port_base + i});
        const dir = try std.fmt.bufPrint(&names[i][1], "/m{d}", .{i});
        const path = try std.fmt.bufPrint(&names[i][2], "/m{d}/db", .{i});
        try simio.disk.mount(dir, @intCast(i));
        h.members[i] = .{ .index = @intCast(i), .host = host, .path = path, .port = @intCast(port_base + i) };
        try h.start(@intCast(i));
    }
    try simio.spawn(sim.machine_harness, initiate_main, .{&h});
    try simio.spawn(sim.machine_harness, watchdog_main, .{&h});
    for (0..options.clients) |c| try simio.spawn(sim.machine_harness, client_main, .{ &h, @as(u8, @intCast(c)) });
    try simio.spawn(sim.machine_harness, final_main, .{&h});

    try drive(&h);
    if (h.failure != null and cli.verbose) simio.dump_tasks();
    for (h.members[0..options.members]) |*m| {
        if (m.up) simio.crash(m.index);
        m.tracking.free_all();
    }
    const result = finish(&h);
    if (viz_io) |io| {
        try trace.write(io, cli.viz.?, seed, &h, &result);
        std.debug.print("viz written to {s}\n", .{cli.viz.?});
    }
    return result;
}

/// The harness's loop: faults, then 100 ms of simulated time, until the
/// final check is done or something failed.
fn drive(h: *Harness) !void {
    var heal_ns: u64 = 0;
    var liveness_deadline: ?u64 = null;
    const workload_deadline = 3_600 * std.time.ns_per_s;
    while (!h.final_done and h.failure == null) {
        if (!h.liveness) {
            try h.inject(&heal_ns);
            if (h.sim.now_ns > workload_deadline) h.fail(.liveness, "the workload did not finish in an hour of simulated time", .{});
        } else {
            if (liveness_deadline == null) {
                liveness_deadline = h.sim.now_ns + 300 * std.time.ns_per_s;
                h.sim.net.heal(h.sim);
                h.sim.disk.persist_probability = 1;
            }
            for (h.members[0..h.options.members], 0..) |m, i| {
                if (!m.up) try h.start(@intCast(i));
            }
            if (h.sim.now_ns > liveness_deadline.?) h.fail(.liveness, "the set did not converge in 300 s after faults stopped", .{});
        }
        h.step(100 * std.time.ns_per_ms);
        if (h.trace) |t| try t.frame(h);
    }
}

fn finish(h: *Harness) Result {
    var hasher = std.hash.Wyhash.init(0);
    hasher.update(std.mem.asBytes(&h.sim.now_ns));
    hasher.update(std.mem.asBytes(&h.sim.switches));
    for (h.histories[0..h.keys()]) |hist| {
        for (hist.writes.items) |w| {
            hasher.update(std.mem.asBytes(&w.outcome));
            const v: i64 = w.value orelse -2;
            hasher.update(std.mem.asBytes(&v));
        }
    }
    var result: Result = .{ .failure = h.failure, .digest = hasher.final(), .stats_line = undefined, .stats_len = 0 };
    const line = std.fmt.bufPrint(&result.stats_line, "stats {any} virtual {d} ms, {d} task switches", .{
        h.stats, h.sim.now_ns / std.time.ns_per_ms, h.sim.switches,
    }) catch &result.stats_line;
    result.stats_len = line.len;
    return result;
}

pub fn main(init: std.process.Init) !void {
    const cli = parse_args(init) catch {
        std.debug.print("usage: vopr-cluster [--seed N] [--ops N] [--members N] [--verbose] " ++
            "[--no-faults] [--check-determinism] [--viz FILE.html]\n", .{});
        std.process.exit(@backingInt(Exit.cli));
    };
    log_verbose = cli.verbose;
    var seed_bytes: [8]u8 = undefined;
    init.io.random(&seed_bytes);
    const seed = cli.seed orelse std.mem.readInt(u64, &seed_bytes, .little);
    std.debug.print("SEED={d}\n", .{seed});
    const gpa = std.heap.smp_allocator;
    const result = try run(gpa, seed, &cli, true, if (cli.viz != null) init.io else null);
    std.debug.print("{s}\n", .{result.stats_line[0..result.stats_len]});
    if (result.failure) |f| {
        dump_log();
        std.debug.print("FAILED (exit {d}): {s}\n", .{ @backingInt(f.code), f.message });
        std.debug.print("reproduce: zig build vopr-cluster -- --seed {d} --verbose\n", .{seed});
        std.process.exit(@backingInt(f.code));
    }
    if (cli.check_determinism) {
        const again = try run(gpa, seed, &cli, false, null);
        if (again.digest != result.digest) {
            std.debug.print("FAILED (exit {d}): seed {d} gave digest {x}, then {x}\n", .{
                @backingInt(Exit.nondeterminism), seed, result.digest, again.digest,
            });
            std.process.exit(@backingInt(Exit.nondeterminism));
        }
    }
    std.debug.print("PASSED digest={x}\n", .{result.digest});
}
