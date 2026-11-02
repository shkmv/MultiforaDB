//! Automatic snapshot eligibility and bounded retries. The owner supplies only
//! exact committed/reclaimable bytes and still proves applier and lease safety.
const std = @import("std");
const journal = @import("repl_journal.zig");
const store = @import("repl_snapshot_store.zig");
const transfer = @import("repl_snapshot_transfer.zig");

pub const bytes_min = 1024 * 1024;
pub const write_reserve_bytes = 4 * journal.payload_bytes_limit;

pub const Policy = struct {
    threshold_bytes: u64 = 256 * 1024 * 1024,
    archive_bytes_max: u64 = store.default_bytes_max,
    transfer_idle_ms: i64 = transfer.idle_ms_default,
    transfer_life_ms: i64 = transfer.life_ms_default,

    pub fn validate(self: *const Policy) !void {
        if ((self.threshold_bytes != 0 and self.threshold_bytes < bytes_min) or
            self.threshold_bytes > std.math.maxInt(i64)) return error.InvalidSnapshotThreshold;
        if (self.archive_bytes_max < bytes_min or
            self.archive_bytes_max > std.math.maxInt(i64)) return error.InvalidSnapshotLimit;
        if (self.transfer_idle_ms < 1000 or self.transfer_idle_ms > 3_600_000 or
            self.transfer_life_ms < self.transfer_idle_ms or
            self.transfer_life_ms > 7 * 24 * 3_600_000) return error.InvalidSnapshotLease;
    }

    pub fn due(self: *const Policy, stats: Stats) bool {
        if (self.threshold_bytes == 0 or stats.reclaimable_bytes == 0) return false;
        const headroom = stats.journal_bytes_max -| write_reserve_bytes;
        const ceiling = @max(bytes_min, headroom / 2);
        const threshold = @min(@max(self.threshold_bytes, stats.image_bytes), ceiling);
        if (stats.reclaimable_bytes >= threshold) return true;
        // A large speculative suffix is not reclaimable. Pressure can prompt
        // earlier work, but never authorizes throwing that suffix/history away.
        return stats.journal_bytes >= headroom -| ceiling / 2 and
            stats.reclaimable_bytes >= bytes_min;
    }
};

pub const Stats = struct {
    reclaimable_bytes: u64,
    image_bytes: u64,
    journal_bytes: u64,
    journal_bytes_max: u64,
};

/// Owned by one maintenance worker. Failed jobs back off to one minute;
/// no eligibility or durability state is remembered across member restarts.
pub const Schedule = struct {
    next_ms: i64 = 0,
    failures: u6 = 0,

    pub fn poll(self: *Schedule, now: i64) bool {
        if (now < self.next_ms) return false;
        self.next_ms = now +| 1000;
        return true;
    }

    pub fn failed(self: *Schedule, now: i64) void {
        const delay = @min(@as(i64, 1000) << self.failures, 60_000);
        self.failures = @min(self.failures +| 1, 6);
        self.next_ms = now +| delay;
    }

    pub fn succeeded(self: *Schedule, now: i64) void {
        self.failures = 0;
        self.next_ms = now +| 1000;
    }
};

const testing = std.testing;

test "snapshot policy requires committed progress even under pressure and honors disable" {
    var policy: Policy = .{};
    var stats: Stats = .{
        .reclaimable_bytes = 0,
        .image_bytes = 0,
        .journal_bytes = 128 * bytes_min,
        .journal_bytes_max = 128 * bytes_min,
    };
    try testing.expect(!policy.due(stats));
    stats.reclaimable_bytes = bytes_min;
    try testing.expect(policy.due(stats));
    policy.threshold_bytes = 0;
    try testing.expect(!policy.due(stats));
}

test "snapshot policy amortizes image rewrite and clamps to reachable journal headroom" {
    const policy: Policy = .{ .threshold_bytes = bytes_min };
    var stats: Stats = .{
        .reclaimable_bytes = 2 * bytes_min,
        .image_bytes = 8 * bytes_min,
        .journal_bytes = 2 * bytes_min,
        .journal_bytes_max = 1024 * bytes_min,
    };
    try testing.expect(!policy.due(stats));
    stats.reclaimable_bytes = 8 * bytes_min;
    try testing.expect(policy.due(stats));
    stats.image_bytes = 1024 * bytes_min;
    stats.journal_bytes_max = write_reserve_bytes + 64 * bytes_min;
    stats.reclaimable_bytes = 32 * bytes_min;
    try testing.expect(policy.due(stats));
    stats.reclaimable_bytes -= 1;
    try testing.expect(!policy.due(stats));
}

test "snapshot policy validates operational limits before opening files" {
    try (Policy{}).validate();
    try (Policy{ .threshold_bytes = 0 }).validate();
    try testing.expectError(
        error.InvalidSnapshotThreshold,
        (Policy{ .threshold_bytes = bytes_min - 1 }).validate(),
    );
    try testing.expectError(
        error.InvalidSnapshotLimit,
        (Policy{ .archive_bytes_max = std.math.maxInt(u64) }).validate(),
    );
    try testing.expectError(
        error.InvalidSnapshotLease,
        (Policy{ .transfer_idle_ms = 999 }).validate(),
    );
    try testing.expectError(
        error.InvalidSnapshotLease,
        (Policy{ .transfer_life_ms = 1000 }).validate(),
    );
    try testing.expectError(
        error.InvalidSnapshotLease,
        (Policy{ .transfer_life_ms = 7 * 24 * 3_600_000 + 1 }).validate(),
    );
}

test "snapshot policy failed jobs back off without an unbounded delay or a busy loop" {
    var schedule: Schedule = .{};
    try testing.expect(schedule.poll(0));
    try testing.expect(!schedule.poll(999));
    schedule.failed(1000);
    try testing.expect(!schedule.poll(1999));
    try testing.expect(schedule.poll(2000));
    schedule.failed(2000);
    try testing.expect(!schedule.poll(3999));
    try testing.expect(schedule.poll(4000));
    for (0..100) |_| schedule.failed(10_000);
    try testing.expectEqual(@as(i64, 70_000), schedule.next_ms);
    schedule.succeeded(20_000);
    try testing.expectEqual(@as(u6, 0), schedule.failures);
    try testing.expect(schedule.poll(21_000));
}
