//! A deterministic `std.Io`: every task of every simulated machine is a fiber on
//! one OS thread, and one seed decides which runs next, what the clock reads,
//! what `random` returns, when a network byte arrives and what a crash keeps on
//! disk. The cluster VOPR (`src/vopr_cluster.zig`) runs whole replica sets on
//! it with the same code a deployment runs; tests/sim/README.md has the design.
//!
//! **What is simulated and what is passed through.** The userdata is a real
//! `std.Io.Threaded`, and the vtable starts as a copy of its vtable: everything
//! that touches scheduling, time, randomness, files or sockets is overridden
//! here, and what remains (stderr locking, terminal queries) is real and
//! harmless. A file or socket call this file does not override would reach the
//! real OS and break determinism, so each family is overridden whole and the
//! rest of the vtable is listed in `unsupported`, which panics.
//!
//! **Scheduling.** Cooperative: a task runs until it blocks in an Io call
//! (futex, sleep, a socket read, joining a task) or yields at a fault point.
//! Among runnable tasks the PRNG picks. When nothing is runnable the clock
//! jumps to the next deadline. Each switch also advances the clock by a little,
//! so work takes time and timeouts can fire while a machine is busy.
//!
//! **Machines.** A task belongs to the machine whose task spawned it. `crash`
//! deletes a machine's tasks without running anything of theirs -- no `defer`,
//! no `errdefer`, exactly what a power loss runs -- drops its connections,
//! reverts its files to what was synced, and frees its memory.

const std = @import("std");
const builtin = @import("builtin");
const Io = std.Io;
const fiber = Io.fiber;
const Alignment = std.mem.Alignment;
const assert = @import("assert.zig").assert;

pub const Disk = @import("sim_disk.zig").Disk;
pub const Net = @import("sim_net.zig").Net;
pub const PartitionMode = @import("sim_net.zig").PartitionMode;

comptime {
    assert(fiber.supported);
}

pub const MachineId = u8;
/// The machine the harness itself runs on. Never crashed.
pub const machine_harness: MachineId = 0xFF;

/// Wall-clock origin of the simulation: `Clock.real` reads this plus the
/// virtual time. A fixed value, so a seed reproduces timestamps too.
pub const epoch_ns: i96 = 1_750_000_000 * std.time.ns_per_s;

const stack_size = 8 * 1024 * 1024;

pub const Options = struct {
    seed: u64,
    /// Virtual time each task switch costs, drawn uniformly from this range.
    switch_cost_ns_min: u64 = 1_000,
    switch_cost_ns_max: u64 = 50_000,
    /// Record where each task blocks, for `dump_tasks`. Slow: debugging only.
    trace_blocks: bool = false,
};

pub const WakeReason = enum { ready, timeout, canceled };

pub const Task = struct {
    id: u64,
    machine: MachineId,
    context: fiber.Context,
    stack: []align(std.heap.page_size_min) u8,
    state: enum { runnable, blocked, finished },
    /// What a blocked task waits for; checked by `futex_wake` and `wake_kind`.
    wait: Wait = .none,
    deadline_ns: ?u64 = null,
    cancelable: bool = false,
    wake_reason: WakeReason = .ready,
    cancel_requested: bool = false,
    protection: Io.CancelProtection = .unblocked,
    start: Start,
    awaiter: ?*Task = null,
    group: ?*GroupState = null,
    /// Whoever awaits this task's result frees it; a group member, or a task
    /// nobody will join, is freed when it finishes.
    detached: bool,
    context_bytes: []u8,
    context_alignment: Alignment,
    result_bytes: []u8,
    result_alignment: Alignment,
    /// Where the task last blocked, when `Options.trace_blocks` is on.
    blocked_at: [16]usize = @splat(0),
    blocked_at_len: usize = 0,

    pub const Wait = union(enum) {
        none,
        futex: *const u32,
        join,
        group: *GroupState,
        /// Something in sim_net or sim_disk; it wakes the task by id.
        io: u64,
    };

    const Start = union(enum) {
        future: *const fn (context: *const anyopaque, result: *anyopaque) void,
        group: *const fn (context: *const anyopaque) void,
    };
};

pub const GroupState = struct {
    members: std.ArrayListUnmanaged(*Task) = .empty,
    awaiter: ?*Task = null,
    machine: MachineId,
};

pub const SimIo = struct {
    threaded: Io.Threaded,
    gpa: std.mem.Allocator,
    options: Options,
    prng: std.Random.DefaultPrng,
    vtable: Io.VTable,
    /// The real Threaded vtable, for the stdio `operate` passes through.
    base: *const Io.VTable,
    scheduler_context: fiber.Context = undefined,
    current: ?*Task = null,
    /// Every live task, in creation order: iteration order is part of what
    /// makes a run reproducible, so nothing here is keyed by address.
    tasks: std.ArrayListUnmanaged(*Task) = .empty,
    next_task_id: u64 = 1,
    now_ns: u64 = 0,
    /// Tasks finished since the last scheduler pass, whose stacks can only be
    /// freed once the scheduler is off them.
    finished: std.ArrayListUnmanaged(*Task) = .empty,
    groups: std.ArrayListUnmanaged(*GroupState) = .empty,
    disk: Disk,
    net: Net,
    /// The machine new root tasks belong to; `spawn` sets it.
    spawning_machine: MachineId = machine_harness,
    switches: u64 = 0,

    pub fn init(self: *SimIo, gpa: std.mem.Allocator, options: Options) void {
        self.* = .{
            .threaded = .init_single_threaded,
            .gpa = gpa,
            .options = options,
            .prng = .init(options.seed),
            .vtable = undefined,
            .base = undefined,
            .disk = .init(gpa),
            .net = .init(gpa),
        };
        self.base = self.threaded.io().vtable;
        self.vtable = make_vtable(self.base);
    }

    pub fn deinit(self: *SimIo) void {
        for (self.tasks.items) |t| self.free_task(t);
        self.tasks.deinit(self.gpa);
        self.release_finished();
        self.finished.deinit(self.gpa);
        for (self.groups.items) |g| {
            g.members.deinit(self.gpa);
            self.gpa.destroy(g);
        }
        self.groups.deinit(self.gpa);
        self.disk.deinit();
        self.net.deinit();
        self.threaded.deinit();
    }

    pub fn io(self: *SimIo) Io {
        return .{ .userdata = &self.threaded, .vtable = &self.vtable };
    }

    pub fn random(self: *SimIo) std.Random {
        return self.prng.random();
    }

    fn from(userdata: ?*anyopaque) *SimIo {
        const t: *Io.Threaded = @ptrCast(@alignCast(userdata));
        return @fieldParentPtr("threaded", t);
    }

    pub fn current_task(self: *SimIo) *Task {
        return self.current orelse @panic("sim_io: an Io call outside any task");
    }

    pub fn current_machine(self: *SimIo) MachineId {
        return if (self.current) |t| t.machine else self.spawning_machine;
    }

    // -- spawning ---------------------------------------------------------

    /// Start `function(args)` as a detached task on `machine`. The harness's
    /// way in: every other task is spawned by a task, and inherits its machine.
    pub fn spawn(self: *SimIo, machine: MachineId, function: anytype, args: anytype) !void {
        const Args = @TypeOf(args);
        const Erased = struct {
            fn start(context: *const anyopaque) void {
                const a: *const Args = @ptrCast(@alignCast(context));
                _ = @call(.auto, function, a.*) catch |err| {
                    std.debug.panic("sim_io: a root task failed: {s}", .{@errorName(err)});
                };
            }
        };
        const saved = self.spawning_machine;
        self.spawning_machine = machine;
        defer self.spawning_machine = saved;
        const task = try self.create_task(
            .{ .group = Erased.start },
            std.mem.asBytes(&args),
            .of(Args),
            0,
            .@"1",
        );
        task.detached = true;
    }

    fn create_task(
        self: *SimIo,
        start: Task.Start,
        context: []const u8,
        context_alignment: Alignment,
        result_len: usize,
        result_alignment: Alignment,
    ) !*Task {
        const task = try self.gpa.create(Task);
        errdefer self.gpa.destroy(task);
        const stack = try std.heap.page_allocator.alignedAlloc(u8, .fromByteUnits(std.heap.page_size_min), stack_size);
        errdefer std.heap.page_allocator.free(stack);
        const ctx = (self.gpa.rawAlloc(@max(context.len, 1), context_alignment, @returnAddress()) orelse
            return error.OutOfMemory)[0..context.len];
        @memcpy(ctx, context);
        const res = (self.gpa.rawAlloc(@max(result_len, 1), result_alignment, @returnAddress()) orelse
            return error.OutOfMemory)[0..result_len];
        // The entry frame: `task_entry` reads the task pointer from the top of
        // the stack, 16-aligned as the ABI wants at a call boundary.
        const top = std.mem.alignBackward(usize, @intFromPtr(stack.ptr) + stack.len - 64, 16);
        @as(*usize, @ptrFromInt(top)).* = @intFromPtr(task);
        task.* = .{
            .id = self.next_task_id,
            .machine = self.current_machine(),
            .context = switch (builtin.cpu.arch) {
                .x86_64 => .{ .rsp = top - @sizeOf(usize), .rbp = 0, .rip = @intFromPtr(&task_entry) },
                .aarch64 => .{ .sp = top, .fp = 0, .pc = @intFromPtr(&task_entry) },
                else => @compileError("sim_io: unsupported architecture"),
            },
            .stack = stack,
            .state = .runnable,
            .start = start,
            .detached = false,
            .context_bytes = ctx,
            .context_alignment = context_alignment,
            .result_bytes = res,
            .result_alignment = result_alignment,
        };
        self.next_task_id += 1;
        try self.tasks.append(self.gpa, task);
        return task;
    }

    fn free_task(self: *SimIo, task: *Task) void {
        std.heap.page_allocator.free(task.stack);
        self.gpa.rawFree(task.context_bytes.ptr[0..@max(task.context_bytes.len, 1)], task.context_alignment, @returnAddress());
        self.gpa.rawFree(task.result_bytes.ptr[0..@max(task.result_bytes.len, 1)], task.result_alignment, @returnAddress());
        self.gpa.destroy(task);
    }

    fn remove_task(self: *SimIo, task: *Task) void {
        for (self.tasks.items, 0..) |t, i| {
            if (t == task) {
                _ = self.tasks.orderedRemove(i);
                return;
            }
        }
    }

    fn release_finished(self: *SimIo) void {
        for (self.finished.items) |t| self.free_task(t);
        self.finished.clearRetainingCapacity();
    }

    // -- the fiber entry ----------------------------------------------------

    fn task_entry() callconv(.naked) void {
        switch (builtin.cpu.arch) {
            .x86_64 => asm volatile (
                \\ movq 8(%%rsp), %%rdi
                \\ jmp %[run:P]
                :
                : [run] "X" (&task_run),
            ),
            .aarch64 => asm volatile (
                \\ ldr x0, [sp]
                \\ b %[run]
                :
                : [run] "X" (&task_run),
            ),
            else => @compileError("sim_io: unsupported architecture"),
        }
    }

    fn task_run(task: *Task) callconv(.withStackAlign(.c, 16)) noreturn {
        const self = the_sim.?;
        switch (task.start) {
            .future => |f| f(task.context_bytes.ptr, task.result_bytes.ptr),
            .group => |f| f(task.context_bytes.ptr),
        }
        self.finish(task);
        unreachable;
    }

    /// The one SimIo a fiber can find without a pointer: tasks start on a
    /// bare stack. One simulation per process at a time.
    var the_sim: ?*SimIo = null;

    fn finish(self: *SimIo, task: *Task) noreturn {
        task.state = .finished;
        if (task.group) |g| {
            for (g.members.items, 0..) |m, i| {
                if (m == task) {
                    _ = g.members.swapRemove(i);
                    break;
                }
            }
            if (g.members.items.len == 0) if (g.awaiter) |a| self.wake(a, .ready);
        }
        if (task.awaiter) |a| self.wake(a, .ready);
        if (task.detached or task.group != null) {
            self.remove_task(task);
            self.finished.append(self.gpa, task) catch @panic("sim_io: out of memory");
        }
        self.switch_to_scheduler(task);
        unreachable;
    }

    // -- blocking and waking -----------------------------------------------

    fn switch_to_scheduler(self: *SimIo, task: *Task) void {
        const s: fiber.Switch = .{ .old = &task.context, .new = &self.scheduler_context };
        _ = fiber.contextSwitch(&s);
    }

    /// Park the current task until something wakes it, its deadline passes,
    /// or -- if `cancelable` and unprotected -- it is canceled.
    pub fn block(self: *SimIo, wait: Task.Wait, deadline_ns: ?u64, cancelable: bool) WakeReason {
        const task = self.current_task();
        if (cancelable and task.cancel_requested and task.protection == .unblocked) return .canceled;
        task.state = .blocked;
        task.wait = wait;
        task.deadline_ns = deadline_ns;
        task.cancelable = cancelable;
        task.wake_reason = .ready;
        if (self.options.trace_blocks) {
            const trace = std.debug.captureCurrentStackTrace(.{ .first_address = @returnAddress() }, &task.blocked_at);
            task.blocked_at_len = trace.return_addresses.len;
        }
        self.switch_to_scheduler(task);
        task.wait = .none;
        task.deadline_ns = null;
        return task.wake_reason;
    }

    pub fn wake(self: *SimIo, task: *Task, reason: WakeReason) void {
        _ = self;
        if (task.state != .blocked) return;
        task.state = .runnable;
        task.wake_reason = reason;
    }

    /// Wake every task blocked on `.io = key`.
    pub fn wake_io(self: *SimIo, key: u64) void {
        for (self.tasks.items) |t| {
            if (t.state == .blocked and t.wait == .io and t.wait.io == key) self.wake(t, .ready);
        }
    }

    /// A point where another task may run first: what preemption would do.
    pub fn yield(self: *SimIo) void {
        const task = self.current orelse return;
        self.switch_to_scheduler(task);
    }

    /// Where an I/O call may let another task go first, one time in eight:
    /// interleavings a real kernel would allow around every system call.
    pub fn fault_point(self: *SimIo) void {
        if (self.current == null) return;
        if (self.prng.random().uintLessThan(u8, 8) == 0) self.yield();
    }

    /// Consume a pending cancelation, if this task may observe one now.
    pub fn cancel_point(self: *SimIo) Io.Cancelable!void {
        const task = self.current orelse return;
        if (task.cancel_requested and task.protection == .unblocked) {
            task.cancel_requested = false;
            return error.Canceled;
        }
    }

    fn request_cancel(self: *SimIo, task: *Task) void {
        if (task.state == .finished) return;
        task.cancel_requested = true;
        if (task.state == .blocked and task.cancelable and task.protection == .unblocked) {
            self.wake(task, .canceled);
        }
    }

    // -- the scheduler -------------------------------------------------------

    pub const RunResult = enum { done, idle, limit };

    /// Run tasks until `done(ctx)` holds, nothing can ever run again, or the
    /// clock passes `until_ns`. Called by the harness, off any task.
    pub fn run_until(self: *SimIo, until_ns: u64, ctx: anytype, comptime done: fn (@TypeOf(ctx)) bool) RunResult {
        assert(self.current == null);
        the_sim = self;
        defer the_sim = null;
        while (true) {
            self.release_finished();
            if (done(ctx)) return .done;
            const task = self.pick_runnable() orelse {
                const next = self.next_deadline() orelse return .idle;
                if (next > until_ns) {
                    self.now_ns = @max(self.now_ns, until_ns);
                    return .limit;
                }
                self.advance_to(next);
                continue;
            };
            if (self.now_ns > until_ns) return .limit;
            self.run_task(task);
        }
    }

    fn pick_runnable(self: *SimIo) ?*Task {
        var count: usize = 0;
        for (self.tasks.items) |t| {
            if (t.state == .runnable) count += 1;
        }
        if (count == 0) return null;
        var pick = self.prng.random().uintLessThan(usize, count);
        for (self.tasks.items) |t| {
            if (t.state != .runnable) continue;
            if (pick == 0) return t;
            pick -= 1;
        }
        unreachable;
    }

    fn next_deadline(self: *SimIo) ?u64 {
        var next: ?u64 = self.net.next_event_ns(self.now_ns);
        for (self.tasks.items) |t| {
            if (t.state != .blocked) continue;
            const d = t.deadline_ns orelse continue;
            next = if (next) |n| @min(n, d) else d;
        }
        return next;
    }

    fn advance_to(self: *SimIo, ns: u64) void {
        self.now_ns = @max(self.now_ns, ns);
        self.fire_timers();
    }

    fn fire_timers(self: *SimIo) void {
        self.net.deliver(self, self.now_ns);
        for (self.tasks.items) |t| {
            if (t.state != .blocked) continue;
            const d = t.deadline_ns orelse continue;
            if (d <= self.now_ns) self.wake(t, .timeout);
        }
    }

    fn run_task(self: *SimIo, task: *Task) void {
        const r = self.prng.random();
        self.now_ns += r.intRangeAtMost(u64, self.options.switch_cost_ns_min, self.options.switch_cost_ns_max);
        self.fire_timers();
        self.switches += 1;
        self.current = task;
        const s: fiber.Switch = .{ .old = &self.scheduler_context, .new = &task.context };
        _ = fiber.contextSwitch(&s);
        self.current = null;
    }

    // -- machines -----------------------------------------------------------

    /// Power loss on `machine`: its tasks vanish mid-instruction, its
    /// connections reset, its files revert to what was synced (plus whatever
    /// unsynced writes the disk decides to keep).
    pub fn crash(self: *SimIo, machine: MachineId) void {
        assert(self.current == null);
        assert(machine != machine_harness);
        var i: usize = 0;
        while (i < self.tasks.items.len) {
            const t = self.tasks.items[i];
            if (t.machine != machine) {
                i += 1;
                continue;
            }
            _ = self.tasks.orderedRemove(i);
            self.free_task(t);
        }
        var g: usize = 0;
        while (g < self.groups.items.len) {
            const group = self.groups.items[g];
            if (group.machine != machine) {
                g += 1;
                continue;
            }
            _ = self.groups.swapRemove(g);
            group.members.deinit(self.gpa);
            self.gpa.destroy(group);
        }
        self.net.crash(self, machine);
        self.disk.crash(self.prng.random(), machine);
    }

    /// Every task, what it waits for and (with `trace_blocks`) where.
    pub fn dump_tasks(self: *SimIo) void {
        for (self.tasks.items) |t| {
            std.debug.print("task {d} machine {d} {t} wait {t} deadline {?d}\n", .{
                t.id, t.machine, t.state, t.wait, t.deadline_ns,
            });
            // Raw return addresses: symbolize with `addr2line -fipe <binary>`.
            // Symbolizing in-process loads the debug info, gigabytes of it.
            for (t.blocked_at[0..t.blocked_at_len]) |a| std.debug.print("  0x{x}\n", .{a});
        }
    }

    pub fn machine_tasks(self: *SimIo, machine: MachineId) usize {
        var n: usize = 0;
        for (self.tasks.items) |t| {
            if (t.machine == machine) n += 1;
        }
        return n;
    }

    // -- time -----------------------------------------------------------------

    pub fn deadline_of(self: *SimIo, timeout: Io.Timeout) ?u64 {
        return switch (timeout) {
            .none => null,
            .duration => |d| self.now_ns +| clamp_ns(d.raw.nanoseconds),
            .deadline => |d| to_virtual(d.raw.nanoseconds, d.clock),
        };
    }

    fn to_virtual(raw: i96, clock: Io.Clock) u64 {
        const v = if (clock == .real) raw - epoch_ns else raw;
        return clamp_ns(v);
    }

    fn clamp_ns(v: i96) u64 {
        if (v <= 0) return 0;
        return @intCast(@min(v, std.math.maxInt(u64)));
    }

    // -- the vtable -----------------------------------------------------------

    fn make_vtable(base: *const Io.VTable) Io.VTable {
        var v = base.*;
        v.async = vt_async;
        v.concurrent = vt_concurrent;
        v.await = vt_await;
        v.cancel = vt_cancel;
        v.groupAsync = vt_group_async;
        v.groupConcurrent = vt_group_concurrent;
        v.groupAwait = vt_group_await;
        v.groupCancel = vt_group_cancel;
        v.recancel = vt_recancel;
        v.swapCancelProtection = vt_swap_cancel_protection;
        v.checkCancel = vt_check_cancel;
        v.futexWait = vt_futex_wait;
        v.futexWaitUncancelable = vt_futex_wait_uncancelable;
        v.futexWake = vt_futex_wake;
        v.now = vt_now;
        v.clockResolution = vt_clock_resolution;
        v.sleep = vt_sleep;
        v.random = vt_random;
        v.operate = vt_operate;
        v.randomSecure = vt_random_secure;
        @import("sim_disk.zig").install(&v);
        @import("sim_net.zig").install(&v);
        unsupported(&v);
        return v;
    }

    fn vt_async(
        userdata: ?*anyopaque,
        result: []u8,
        result_alignment: Alignment,
        context: []const u8,
        context_alignment: Alignment,
        start: *const fn (context: *const anyopaque, result: *anyopaque) void,
    ) ?*Io.AnyFuture {
        return vt_concurrent(userdata, result.len, result_alignment, context, context_alignment, start) catch {
            start(context.ptr, result.ptr);
            return null;
        };
    }

    fn vt_concurrent(
        userdata: ?*anyopaque,
        result_len: usize,
        result_alignment: Alignment,
        context: []const u8,
        context_alignment: Alignment,
        start: *const fn (context: *const anyopaque, result: *anyopaque) void,
    ) Io.ConcurrentError!*Io.AnyFuture {
        const self = from(userdata);
        const task = self.create_task(.{ .future = start }, context, context_alignment, result_len, result_alignment) catch
            return error.ConcurrencyUnavailable;
        return @ptrCast(task);
    }

    fn join(self: *SimIo, task: *Task, result: []u8) void {
        if (task.state != .finished) {
            task.awaiter = self.current_task();
            while (task.state != .finished) _ = self.block(.join, null, false);
        }
        @memcpy(result, task.result_bytes[0..result.len]);
        self.remove_task(task);
        self.free_task(task);
    }

    fn vt_await(userdata: ?*anyopaque, any_future: *Io.AnyFuture, result: []u8, _: Alignment) void {
        const self = from(userdata);
        self.join(@ptrCast(@alignCast(any_future)), result);
    }

    fn vt_cancel(userdata: ?*anyopaque, any_future: *Io.AnyFuture, result: []u8, _: Alignment) void {
        const self = from(userdata);
        const task: *Task = @ptrCast(@alignCast(any_future));
        self.request_cancel(task);
        self.join(task, result);
    }

    fn group_state(self: *SimIo, group: *Io.Group) *GroupState {
        if (group.token.raw) |token| return @ptrCast(@alignCast(token));
        const state = self.gpa.create(GroupState) catch @panic("sim_io: out of memory");
        state.* = .{ .machine = self.current_machine() };
        self.groups.append(self.gpa, state) catch @panic("sim_io: out of memory");
        group.token.raw = state;
        return state;
    }

    fn vt_group_async(
        userdata: ?*anyopaque,
        group: *Io.Group,
        context: []const u8,
        context_alignment: Alignment,
        start: *const fn (context: *const anyopaque) void,
    ) void {
        vt_group_concurrent(userdata, group, context, context_alignment, start) catch
            @panic("sim_io: out of memory");
    }

    fn vt_group_concurrent(
        userdata: ?*anyopaque,
        group: *Io.Group,
        context: []const u8,
        context_alignment: Alignment,
        start: *const fn (context: *const anyopaque) void,
    ) Io.ConcurrentError!void {
        const self = from(userdata);
        const state = self.group_state(group);
        const task = self.create_task(.{ .group = start }, context, context_alignment, 0, .@"1") catch
            return error.ConcurrencyUnavailable;
        task.group = state;
        state.members.append(self.gpa, task) catch return error.ConcurrencyUnavailable;
    }

    fn group_drain(self: *SimIo, state: *GroupState) void {
        while (state.members.items.len > 0) {
            state.awaiter = self.current_task();
            _ = self.block(.{ .group = state }, null, false);
        }
        state.awaiter = null;
    }

    fn group_release(self: *SimIo, group: *Io.Group, state: *GroupState) void {
        for (self.groups.items, 0..) |g, i| {
            if (g == state) {
                _ = self.groups.swapRemove(i);
                break;
            }
        }
        state.members.deinit(self.gpa);
        self.gpa.destroy(state);
        group.token.raw = null;
    }

    fn vt_group_await(userdata: ?*anyopaque, group: *Io.Group, token: *anyopaque) Io.Cancelable!void {
        const self = from(userdata);
        const state: *GroupState = @ptrCast(@alignCast(token));
        while (state.members.items.len > 0) {
            state.awaiter = self.current_task();
            if (self.block(.{ .group = state }, null, true) == .canceled) {
                // Canceled while waiting: the members are canceled too, and the
                // group still ends empty, as `Group.await` asserts.
                self.current_task().cancel_requested = false;
                for (state.members.items) |m| self.request_cancel(m);
                self.group_drain(state);
                self.group_release(group, state);
                return error.Canceled;
            }
        }
        state.awaiter = null;
        self.group_release(group, state);
    }

    fn vt_group_cancel(userdata: ?*anyopaque, group: *Io.Group, token: *anyopaque) void {
        const self = from(userdata);
        const state: *GroupState = @ptrCast(@alignCast(token));
        for (state.members.items) |m| self.request_cancel(m);
        self.group_drain(state);
        self.group_release(group, state);
    }

    fn vt_recancel(userdata: ?*anyopaque) void {
        const self = from(userdata);
        self.current_task().cancel_requested = true;
    }

    fn vt_swap_cancel_protection(userdata: ?*anyopaque, new: Io.CancelProtection) Io.CancelProtection {
        const self = from(userdata);
        const task = self.current orelse return .unblocked;
        const old = task.protection;
        task.protection = new;
        return old;
    }

    fn vt_check_cancel(userdata: ?*anyopaque) Io.Cancelable!void {
        return from(userdata).cancel_point();
    }

    fn vt_futex_wait(userdata: ?*anyopaque, ptr: *const u32, expected: u32, timeout: Io.Timeout) Io.Cancelable!void {
        const self = from(userdata);
        try self.cancel_point();
        if (@atomicLoad(u32, ptr, .acquire) != expected) return;
        const reason = self.block(.{ .futex = ptr }, self.deadline_of(timeout), true);
        if (reason == .canceled) {
            self.current_task().cancel_requested = false;
            return error.Canceled;
        }
    }

    fn vt_futex_wait_uncancelable(userdata: ?*anyopaque, ptr: *const u32, expected: u32) void {
        const self = from(userdata);
        if (@atomicLoad(u32, ptr, .acquire) != expected) return;
        _ = self.block(.{ .futex = ptr }, null, false);
    }

    fn vt_futex_wake(userdata: ?*anyopaque, ptr: *const u32, max_waiters: u32) void {
        const self = from(userdata);
        // Which waiter a real futex wakes is unspecified, so the seed decides.
        var left = max_waiters;
        while (left > 0) : (left -= 1) {
            var count: usize = 0;
            for (self.tasks.items) |t| {
                if (t.state == .blocked and t.wait == .futex and t.wait.futex == ptr) count += 1;
            }
            if (count == 0) return;
            var pick = self.prng.random().uintLessThan(usize, count);
            for (self.tasks.items) |t| {
                if (!(t.state == .blocked and t.wait == .futex and t.wait.futex == ptr)) continue;
                if (pick == 0) {
                    self.wake(t, .ready);
                    break;
                }
                pick -= 1;
            }
        }
    }

    fn vt_now(userdata: ?*anyopaque, clock: Io.Clock) Io.Timestamp {
        const self = from(userdata);
        const v: i96 = self.now_ns;
        return .{ .nanoseconds = if (clock == .real) epoch_ns + v else v };
    }

    fn vt_clock_resolution(_: ?*anyopaque, _: Io.Clock) Io.Clock.ResolutionError!Io.Duration {
        return .{ .nanoseconds = 1 };
    }

    fn vt_sleep(userdata: ?*anyopaque, timeout: Io.Timeout) Io.Cancelable!void {
        const self = from(userdata);
        try self.cancel_point();
        const deadline = self.deadline_of(timeout) orelse {
            if (self.block(.none, null, true) == .canceled) {
                self.current_task().cancel_requested = false;
                return error.Canceled;
            }
            return;
        };
        while (self.now_ns < deadline) {
            if (self.block(.none, deadline, true) == .canceled) {
                self.current_task().cancel_requested = false;
                return error.Canceled;
            }
        }
    }

    fn vt_operate(userdata: ?*anyopaque, op: Io.Operation) Io.Cancelable!Io.Operation.Result {
        const self = from(userdata);
        const disk = @import("sim_disk.zig");
        const net = @import("sim_net.zig");
        switch (op) {
            .file_read_streaming => |o| if (self.disk.owns(o.file.handle)) return .{
                .file_read_streaming = disk.read_streaming(self, o.file, o.data),
            },
            .file_write_streaming => |o| if (self.disk.owns(o.file.handle)) return .{
                .file_write_streaming = disk.write_streaming(self, o.file, o.header, o.data, o.splat),
            },
            .net_read => |o| return .{ .net_read = net.read(self, o.socket_handle, o.data) catch |err| switch (err) {
                error.Canceled => return error.Canceled,
                else => |e| e,
            } },
            .net_write => |o| return .{ .net_write = net.write(self, o.socket_handle, o.header, o.data, o.splat) },
            .net_receive, .net_send, .device_io_control => @panic("sim_io: unsupported operation"),
        }
        // Real stdio: the engine's own warnings, printed as they are.
        return self.base.operate(userdata, op);
    }

    fn vt_random(userdata: ?*anyopaque, buffer: []u8) void {
        from(userdata).prng.random().bytes(buffer);
    }

    fn vt_random_secure(userdata: ?*anyopaque, buffer: []u8) Io.RandomSecureError!void {
        from(userdata).prng.random().bytes(buffer);
    }

    /// Everything that would reach the OS for a process, a path or a file the
    /// simulation does not model. Panics name the entry, so a new caller is a
    /// loud failure rather than a silent escape from determinism.
    fn unsupported(v: *Io.VTable) void {
        const names = .{
            "processExecutableOpen",  "processExecutablePath",   "processSetCurrentDir",
            "processSetCurrentPath",  "processReplace",          "processSpawn",
            "childWait",              "childKill",               "progressParentFile",
            "inheritParentDir",       "inheritParentFile",       "batchAwaitAsync",
            "batchAwaitConcurrent",   "batchCancel",             "fileMemoryMapCreate",
            "fileMemoryMapDestroy",   "fileMemoryMapSetLength",  "fileMemoryMapRead",
            "fileMemoryMapWrite",     "netListenUnix",           "netConnectUnix",
            "netSocketCreatePair",    "netInterfaceNameResolve", "netInterfaceName",
            "dirSymLink",             "dirReadLink",             "dirSetOwner",
            "dirSetFileOwner",        "dirSetPermissions",       "dirSetFilePermissions",
            "dirSetTimestamps",       "dirHardLink",             "fileSetOwner",
            "fileSetPermissions",     "fileSetTimestamps",       "fileHardLink",
            "fileRealPath",           "dirRealPath",             "dirRealPathFile",
            "fileWriteFileStreaming", "fileWriteFilePositional", "dirCreateFileAtomic",
            "netBindIp",              "netWriteFile",
        };
        inline for (names) |name| {
            const F = @typeInfo(@FieldType(Io.VTable, name)).pointer.child;
            @field(v, name) = Panic(F, name).f;
        }
    }

    fn Panic(comptime F: type, comptime name: []const u8) type {
        const info = @typeInfo(F).@"fn";
        const R = info.return_type.?;
        const P = info.param_types;
        const msg = "sim_io: unsupported Io call " ++ name;
        return switch (P.len) {
            1 => struct {
                fn f(_: P[0].?) R {
                    @panic(msg);
                }
            },
            2 => struct {
                fn f(_: P[0].?, _: P[1].?) R {
                    @panic(msg);
                }
            },
            3 => struct {
                fn f(_: P[0].?, _: P[1].?, _: P[2].?) R {
                    @panic(msg);
                }
            },
            4 => struct {
                fn f(_: P[0].?, _: P[1].?, _: P[2].?, _: P[3].?) R {
                    @panic(msg);
                }
            },
            5 => struct {
                fn f(_: P[0].?, _: P[1].?, _: P[2].?, _: P[3].?, _: P[4].?) R {
                    @panic(msg);
                }
            },
            6 => struct {
                fn f(_: P[0].?, _: P[1].?, _: P[2].?, _: P[3].?, _: P[4].?, _: P[5].?) R {
                    @panic(msg);
                }
            },
            else => @compileError("sim_io: Panic stub for an Io call with too many parameters: " ++ name),
        };
    }
};
