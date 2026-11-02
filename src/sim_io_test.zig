//! The simulated Io's own gate: scheduling, time, cancelation, groups, the
//! network and the disk, each checked against what `std.Io` promises -- and
//! determinism, the property everything in tests/sim stands on.

const std = @import("std");
const Io = std.Io;
const sim = @import("sim_io.zig");
const testing = std.testing;

const Trace = struct {
    buf: std.ArrayListUnmanaged(u8) = .empty,
    fn add(self: *Trace, byte: u8) void {
        self.buf.append(testing.allocator, byte) catch unreachable;
    }
};

const Shared = struct {
    io: Io,
    mutex: Io.Mutex = .init,
    cond: Io.Condition = .init,
    items: u32 = 0,
    consumed: u32 = 0,
    trace: *Trace,
};

fn producer(s: *Shared) !void {
    for (0..20) |_| {
        try s.io.sleep(.fromMilliseconds(3), .awake);
        try s.mutex.lock(s.io);
        s.items += 1;
        s.trace.add('p');
        s.cond.signal(s.io);
        s.mutex.unlock(s.io);
    }
}

fn consumer(s: *Shared, tag: u8) !void {
    while (true) {
        try s.mutex.lock(s.io);
        defer s.mutex.unlock(s.io);
        while (s.items == 0) {
            if (s.consumed == 20) return;
            try s.cond.wait(s.io, &s.mutex);
        }
        s.items -= 1;
        s.consumed += 1;
        s.trace.add(tag);
        if (s.consumed == 20) s.cond.broadcast(s.io);
    }
}

fn finished(s: *Shared) bool {
    return s.consumed == 20;
}

fn run_pc(seed: u64, trace: *Trace) !u64 {
    var simio: sim.SimIo = undefined;
    simio.init(testing.allocator, .{ .seed = seed });
    defer simio.deinit();
    var shared: Shared = .{ .io = simio.io(), .trace = trace };
    try simio.spawn(0, producer, .{&shared});
    try simio.spawn(0, consumer, .{ &shared, 'a' });
    try simio.spawn(0, consumer, .{ &shared, 'b' });
    try testing.expectEqual(.done, simio.run_until(std.math.maxInt(u64), &shared, finished));
    // Let the consumers see the final broadcast and finish.
    _ = simio.run_until(std.math.maxInt(u64), &shared, struct {
        fn f(_: *Shared) bool {
            return false;
        }
    }.f);
    try testing.expectEqual(@as(usize, 0), simio.tasks.items.len);
    return simio.now_ns;
}

test "mutex and condition hand work between tasks, and a seed decides the order" {
    var a: Trace = .{};
    defer a.buf.deinit(testing.allocator);
    var b: Trace = .{};
    defer b.buf.deinit(testing.allocator);
    var c: Trace = .{};
    defer c.buf.deinit(testing.allocator);
    const t1 = try run_pc(7, &a);
    const t2 = try run_pc(7, &b);
    try testing.expectEqualStrings(a.buf.items, b.buf.items);
    try testing.expectEqual(t1, t2);
    // Sleeping 20 x 3 ms takes at least 60 ms of virtual time and no real time.
    try testing.expect(t1 >= 60 * std.time.ns_per_ms);
    var differs = false;
    for (8..40) |seed| {
        c.buf.clearRetainingCapacity();
        _ = try run_pc(seed, &c);
        if (!std.mem.eql(u8, a.buf.items, c.buf.items)) differs = true;
    }
    try testing.expect(differs);
}

const Canceled = struct {
    io: Io,
    started: u32 = 0,
    stopped: u32 = 0,
    done: bool = false,
};

fn sleeper(c: *Canceled) Io.Cancelable!void {
    c.started += 1;
    defer c.stopped += 1;
    try c.io.sleep(.fromSeconds(3600), .awake);
}

fn counter(c: *Canceled, n: u32) u32 {
    _ = c;
    return n * 2;
}

fn canceler(c: *Canceled) !void {
    var group: Io.Group = .init;
    for (0..5) |_| try group.concurrent(c.io, sleeper, .{c});
    try c.io.sleep(.fromMilliseconds(10), .awake);
    group.cancel(c.io);
    // A future's result comes back through await; cancel on a finished one is
    // the same as await.
    var f = c.io.async(counter, .{ c, 21 });
    try testing.expectEqual(@as(u32, 42), f.await(c.io));
    var g = try c.io.concurrent(sleeper, .{c});
    g.cancel(c.io) catch {};
    c.done = true;
}

test "a canceled group ends every member, and futures return their results" {
    var simio: sim.SimIo = undefined;
    simio.init(testing.allocator, .{ .seed = 3 });
    defer simio.deinit();
    var c: Canceled = .{ .io = simio.io() };
    try simio.spawn(0, canceler, .{&c});
    _ = simio.run_until(std.math.maxInt(u64), &c, struct {
        fn f(x: *Canceled) bool {
            return x.done;
        }
    }.f);
    try testing.expect(c.done);
    try testing.expectEqual(@as(u32, 6), c.started);
    try testing.expectEqual(@as(u32, 6), c.stopped);
    // Canceled, not slept out: virtual time is nowhere near an hour.
    try testing.expect(simio.now_ns < std.time.ns_per_s);
}

const Wire = struct {
    io: Io,
    got: [64]u8 = undefined,
    got_len: usize = 0,
    eof: bool = false,
    refused: bool = false,
};

fn server(w: *Wire) !void {
    var addr = try Io.net.IpAddress.parse("127.0.0.1", 27001);
    var listener = try addr.listen(w.io, .{});
    const stream = try listener.accept(w.io);
    var buf: [16]u8 = undefined;
    var reader = stream.reader(w.io, &buf);
    while (true) {
        const n = reader.interface.readSliceShort(w.got[w.got_len..]) catch break;
        if (n == 0) break;
        w.got_len += n;
    }
    w.eof = true;
    stream.close(w.io);
    listener.deinit(w.io);
}

fn client(w: *Wire) !void {
    var addr = try Io.net.IpAddress.parse("127.0.0.1", 27001);
    try w.io.sleep(.fromMilliseconds(1), .awake);
    const stream = try addr.connect(w.io, .{ .mode = .stream });
    var buf: [8]u8 = undefined;
    var writer = stream.writer(w.io, &buf);
    try writer.interface.writeAll("hello over a simulated wire");
    try writer.interface.flush();
    stream.close(w.io);
    var none = try Io.net.IpAddress.parse("127.0.0.1", 27009);
    _ = none.connect(w.io, .{ .mode = .stream }) catch |err| {
        if (err == error.ConnectionRefused) w.refused = true;
    };
}

test "bytes cross the network in order, short reads and all, then EOF" {
    var simio: sim.SimIo = undefined;
    simio.init(testing.allocator, .{ .seed = 11 });
    defer simio.deinit();
    var w: Wire = .{ .io = simio.io() };
    try simio.spawn(1, server, .{&w});
    try simio.spawn(2, client, .{&w});
    _ = simio.run_until(std.math.maxInt(u64), &w, struct {
        fn f(x: *Wire) bool {
            return x.eof and x.refused;
        }
    }.f);
    try testing.expectEqualStrings("hello over a simulated wire", w.got[0..w.got_len]);
    try testing.expect(w.refused);
}

const Files = struct {
    io: Io,
    phase: u8 = 0,
    read_back: [32]u8 = undefined,
    read_len: usize = 0,
};

fn writer_task(f: *Files) !void {
    const dir = Io.Dir.cwd();
    const file = try dir.createFile(f.io, "/m1/data", .{ .read = true });
    try file.writePositionalAll(f.io, "synced", 0);
    try file.sync(f.io);
    try file.writePositionalAll(f.io, "-and-not", 6);
    f.phase = 1;
    try f.io.sleep(.fromSeconds(3600), .awake); // crashed long before this
}

fn reader_task(f: *Files) !void {
    const file = try Io.Dir.cwd().openFile(f.io, "/m1/data", .{});
    defer file.close(f.io);
    f.read_len = try file.readPositionalAll(f.io, &f.read_back, 0);
    f.phase = 2;
}

test "a crash reverts a machine's files to what was synced" {
    var simio: sim.SimIo = undefined;
    simio.init(testing.allocator, .{ .seed = 5 });
    defer simio.deinit();
    try simio.disk.mount("/m1", 1);
    simio.disk.persist_probability = 0;
    var f: Files = .{ .io = simio.io() };
    try simio.spawn(1, writer_task, .{&f});
    const at_phase = struct {
        fn one(x: *Files) bool {
            return x.phase == 1;
        }
        fn two(x: *Files) bool {
            return x.phase == 2;
        }
    };
    _ = simio.run_until(std.math.maxInt(u64), &f, at_phase.one);
    try testing.expectEqual(@as(usize, 1), simio.machine_tasks(1));
    simio.crash(1);
    try testing.expectEqual(@as(usize, 0), simio.machine_tasks(1));
    try simio.spawn(1, reader_task, .{&f});
    _ = simio.run_until(std.math.maxInt(u64), &f, at_phase.two);
    try testing.expectEqualStrings("synced", f.read_back[0..f.read_len]);
}
