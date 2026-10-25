//! The cluster clock: the number `operationTime` and `$clusterTime` report.
//!
//! Pure, like `cursor.zig` and `session.zig` next door -- no engine, no socket,
//! no allocator -- because the one property that matters here is *monotonicity*,
//! and monotonicity is exactly what a test with a hostile wall clock can pin
//! down and an integration test cannot.
//!
//! ## What it is
//!
//! A MongoDB `Timestamp`: 64 bits, the high 32 being wall-clock seconds and the
//! low 32 an ordinal within that second. Packed rather than a pair of fields
//! because packed *is* the wire format, and because comparison and "the next
//! one" are then a plain integer `>` and `+ 1` instead of two cases that have
//! to agree.
//!
//! ## What the measurement said, and what follows from it
//!
//! Measured on 2026-08-11 against a single-node `rs0`, mongod 8.3.7, over raw
//! OP_MSG; `docs/M4_5_CLUSTER_CLOCK_DESIGN_REVIEW.md` has the whole table.
//!
//!   - **It does not tick on its own.** Idle for three seconds, `$clusterTime`
//!     did not move. So `tick` is called by writes and by nothing else -- that
//!     is not a simplification of what mongod does here, it is what mongod does
//!     here.
//!   - **A future `afterClusterTime` is refused, not waited for**, at 0 ms and
//!     one second ahead. Which is why there is no waiting anywhere in this
//!     module: on a primary there is nothing to catch up to.
//!   - **A client may push the clock forward by up to a year** by gossiping
//!     one. +1 s, +10 s, +60 s, +600 s and +3600 s were all accepted and
//!     followed; only +400 days answered ClusterTimeFailsRateLimiter. So
//!     `gossip` is bounded against the *wall clock*, not against the current
//!     value, and the bound is not a security boundary -- see `drift_max_secs`.

const std = @import("std");
// Always active, including in the default ReleaseFast build -- see assert.zig.
const assert = @import("assert.zig").assert;
const assert_msg = @import("assert.zig").assert_msg;

/// A packed MongoDB `Timestamp`, which is also `bson.Value.timestamp`'s
/// representation, so nothing converts on the way to the wire.
pub const Time = u64;

pub fn secs_of(t: Time) u32 {
    return @intCast(t >> 32);
}

pub fn ordinal_of(t: Time) u32 {
    return @truncate(t);
}

pub fn pack(secs: u32, ordinal: u32) Time {
    return (@as(Time, secs) << 32) | ordinal;
}

/// How far ahead of this machine's wall clock a gossiped time may be, in
/// seconds. mongod's `maxAcceptableLogicalClockDriftSecs`, one year, measured
/// by bisection rather than recalled: +3600 s was accepted and +400 days was
/// not.
///
/// A year is absurd as a security boundary and is not one. Any client may push
/// the clock to the edge of it, and having done so may have any
/// `afterClusterTime` below that accepted -- so this bounds *damage*, not
/// authority: it keeps a corrupted timestamp from moving the clock to the end
/// of time, after which every later `afterClusterTime` would be refused
/// forever. Reproducing the number reproduces that intent.
pub const drift_max_secs: u32 = 365 * 24 * 60 * 60;

pub const GossipError = error{
    /// mongod's ClusterTimeFailsRateLimiter (205).
    ClusterTimeTooFarAhead,
};

pub const Clock = struct {
    /// A **leaf** mutex: nothing else is taken while it is held. The clock is
    /// read on every reply and advanced on every write, so it is on the hottest
    /// path in the server and must not be able to wait on anything.
    mutex: std.Io.Mutex = .init,
    now: Time = 0,

    /// The timestamp for a write, and the only thing that moves the clock
    /// forward on its own.
    ///
    /// A new second restarts the ordinal at 1; the same second or an *earlier*
    /// one gets the next ordinal. That second case is the whole point: a wall
    /// clock that steps backwards -- NTP, a VM restored from a snapshot, an
    /// operator -- must not be able to hand out a timestamp already given away,
    /// or a client's `afterClusterTime` starts being refused for writes that
    /// did happen.
    pub fn tick(self: *Clock, io: std.Io, wall_secs: u32) Time {
        self.mutex.lock(io) catch {
            // Cancellation on the write path. Advancing without the mutex risks
            // handing two writers the same value; refusing to advance would
            // hand out one that is *behind*, which is the property this whole
            // module exists to keep. The first is recoverable by the caller
            // being one command, the second is not.
            self.now += 1;
            return self.now;
        };
        defer self.mutex.unlock(io);
        const fresh = pack(wall_secs, 1);
        self.now = if (fresh > self.now) fresh else self.now + 1;
        assert_msg(self.now > 0, "a cluster time of zero means 'no time' on the wire");
        return self.now;
    }

    /// Fold in a time a client gossiped, or refuse it for being too far ahead
    /// of this machine's wall clock.
    ///
    /// Refusing does not advance anything, and accepting a time *below* the
    /// current one is a no-op rather than an error -- the clock is a maximum,
    /// and a client repeating an old one is the ordinary case, not a fault.
    pub fn gossip(self: *Clock, io: std.Io, t: Time, wall_secs: u32) GossipError!void {
        if (secs_of(t) > wall_secs +| drift_max_secs) return error.ClusterTimeTooFarAhead;
        self.mutex.lock(io) catch return;
        defer self.mutex.unlock(io);
        if (t > self.now) self.now = t;
    }

    pub fn read(self: *Clock, io: std.Io) Time {
        self.mutex.lock(io) catch return self.now;
        defer self.mutex.unlock(io);
        return self.now;
    }

    /// Put the clock back where a checkpoint left it. An open only ever moves
    /// it forward, so a catalog written before this section existed -- reading
    /// as zero -- costs the first write of the next run and nothing else.
    pub fn restore(self: *Clock, t: Time) void {
        if (t > self.now) self.now = t;
    }

    /// `restore` on a running engine: a follower applying a leader's outcome.
    pub fn advance(self: *Clock, io: std.Io, t: Time) void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (t > self.now) self.now = t;
    }
};

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const testing = std.testing;

const TestClock = struct {
    threaded: std.Io.Threaded,
    clock: Clock = .{},

    fn init() TestClock {
        return .{ .threaded = std.Io.Threaded.init(testing.allocator, .{}) };
    }

    fn io(self: *TestClock) std.Io {
        return self.threaded.io();
    }

    fn deinit(self: *TestClock) void {
        self.threaded.deinit();
    }
};

test "a new second restarts the ordinal, the same second advances it" {
    var tc = TestClock.init();
    defer tc.deinit();

    const a = tc.clock.tick(tc.io(), 1000);
    try testing.expectEqual(pack(1000, 1), a);
    try testing.expectEqual(pack(1000, 2), tc.clock.tick(tc.io(), 1000));
    try testing.expectEqual(pack(1000, 3), tc.clock.tick(tc.io(), 1000));
    try testing.expectEqual(pack(1001, 1), tc.clock.tick(tc.io(), 1001));
    try testing.expectEqual(@as(u32, 1001), secs_of(tc.clock.read(tc.io())));
    try testing.expectEqual(@as(u32, 1), ordinal_of(tc.clock.read(tc.io())));
}

test "a wall clock that steps backwards cannot hand out a time twice" {
    // The property the whole module exists for, and the one an integration test
    // cannot reach: NTP, a restored snapshot or an operator moves the clock
    // back, and a timestamp already given to a client must not be given again.
    // Mutation: make `tick` take `fresh` whenever the second differs rather
    // than when it is greater, and this goes red on the third line.
    var tc = TestClock.init();
    defer tc.deinit();

    const high = tc.clock.tick(tc.io(), 5000);
    const back = tc.clock.tick(tc.io(), 4000);
    try testing.expect(back > high);
    try testing.expectEqual(pack(5000, 2), back);
    // Still stuck to the older second while the wall clock catches up...
    for (0..10) |_| {
        const t = tc.clock.tick(tc.io(), 4000);
        try testing.expect(t > back);
        try testing.expectEqual(@as(u32, 5000), secs_of(t));
    }
    // ...and it rejoins the wall clock once that is genuinely ahead again.
    try testing.expectEqual(pack(5001, 1), tc.clock.tick(tc.io(), 5001));
}

test "gossip takes the maximum and refuses only what is far ahead of the wall" {
    var tc = TestClock.init();
    defer tc.deinit();
    _ = tc.clock.tick(tc.io(), 1000);

    // Behind is a no-op, not an error: a client repeating an old time is the
    // ordinary case.
    try tc.clock.gossip(tc.io(), pack(500, 9), 1000);
    try testing.expectEqual(pack(1000, 1), tc.clock.read(tc.io()));

    // Ahead is taken, and by a lot -- measured, +3600 s is accepted.
    try tc.clock.gossip(tc.io(), pack(4600, 7), 1000);
    try testing.expectEqual(pack(4600, 7), tc.clock.read(tc.io()));

    // The bound is against the *wall clock*, not against the current value:
    // the clock is at 4600 and 1000 + a year is still the ceiling.
    try testing.expectError(
        error.ClusterTimeTooFarAhead,
        tc.clock.gossip(tc.io(), pack(1000 + drift_max_secs + 1, 1), 1000),
    );
    // A refusal moves nothing.
    try testing.expectEqual(pack(4600, 7), tc.clock.read(tc.io()));
    // And the edge is inclusive.
    try tc.clock.gossip(tc.io(), pack(1000 + drift_max_secs, 1), 1000);
    try testing.expectEqual(pack(1000 + drift_max_secs, 1), tc.clock.read(tc.io()));
}

test "a restored clock only ever moves forward" {
    var tc = TestClock.init();
    defer tc.deinit();
    _ = tc.clock.tick(tc.io(), 9000);

    tc.clock.restore(pack(1, 1));
    try testing.expectEqual(pack(9000, 1), tc.clock.read(tc.io()));
    tc.clock.restore(pack(9999, 4));
    try testing.expectEqual(pack(9999, 4), tc.clock.read(tc.io()));
    // And a write after a restore continues from it rather than from the wall,
    // which is what makes a restart invisible to a client holding a timestamp.
    try testing.expectEqual(pack(9999, 5), tc.clock.tick(tc.io(), 9000));
}

test "an ordinal that fills its field carries into the second" {
    // Four billion writes inside one second is not a real workload, but the
    // arithmetic has to stay monotonic at the boundary rather than wrap to
    // zero -- which would hand out a time older than every one before it.
    var tc = TestClock.init();
    defer tc.deinit();
    tc.clock.restore(pack(1000, std.math.maxInt(u32)));

    const rolled = tc.clock.tick(tc.io(), 1000);
    try testing.expectEqual(pack(1001, 0), rolled);
    try testing.expect(rolled > pack(1000, std.math.maxInt(u32)));
    // The wall clock reaching that second does not pull it back down.
    try testing.expect(tc.clock.tick(tc.io(), 1001) > rolled);
}
