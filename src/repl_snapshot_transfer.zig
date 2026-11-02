//! Bounded received-image sessions. Authentication and Raft contact belong to
//! the Node; this module owns tokens, staged Generations and worker lifetimes.
const std = @import("std");
const atomic = @import("atomic.zig");
const generation = @import("repl_snapshot_generation.zig");
const archive = @import("repl_snapshot.zig");
const journal = @import("repl_journal.zig");
const meta = @import("repl_meta.zig");
const materialization = @import("materialization.zig");
const assert = @import("assert.zig").assert;

pub const idle_ms_default: i64 = 30_000;
pub const life_ms_default: i64 = 3_600_000;

pub fn now_ms(io: std.Io) i64 {
    return std.Io.Timestamp.now(io, .awake).toMilliseconds();
}

pub const Permit = struct {
    io: std.Io,
    valid: *const std.atomic.Value(bool),
    deadline_ms: *const atomic.Value(i64),

    pub fn allows(self: Permit, now: i64) bool {
        return self.valid.load(.acquire) and now <= self.deadline_ms.load(.acquire);
    }

    pub fn check(context: *anyopaque) !void {
        const self: *Permit = @ptrCast(@alignCast(context));
        if (!self.allows(now_ms(self.io))) return error.SnapshotLeaseExpired;
    }
};

pub const Authority = struct {
    cluster: [16]u8,
    term: u64,
    leader: usize,
    permit: ?Permit = null,

    pub fn same(self: Authority, other: Authority) bool {
        return self.term == other.term and self.leader == other.leader and
            std.mem.eql(u8, &self.cluster, &other.cluster);
    }
};

pub const Offer = struct {
    id: [16]u8,
    image: [16]u8,
    authority: Authority,
    base: journal.Anchor,
    bytes: u64,

    pub fn validate(self: *const Offer, bytes_max: u64) !void {
        if (!materialization.uuid_valid(self.id) or !materialization.uuid_valid(self.image) or
            !materialization.uuid_valid(self.authority.cluster) or self.authority.leader >= 7 or
            self.base.position.index == 0 or self.base.position.term == 0 or
            self.base.position.index > std.math.maxInt(i64) or
            self.base.position.term > std.math.maxInt(i64) or
            self.authority.term > std.math.maxInt(i64) or
            self.authority.term < self.base.position.term or
            self.bytes < archive.header_len + archive.frame_header_len + 1 or
            self.bytes > bytes_max or self.authority.permit != null)
        {
            return error.InvalidSnapshotOffer;
        }
    }

    pub fn same(self: *const Offer, other: *const Offer) bool {
        return self.authority.same(other.authority) and self.bytes == other.bytes and
            std.meta.eql(self.base, other.base) and std.mem.eql(u8, &self.id, &other.id) and
            std.mem.eql(u8, &self.image, &other.image);
    }
};

pub const Phase = enum { receiving, queued, validating, installing, installed, failed };

pub const Status = struct {
    token: [16]u8,
    phase: Phase,
    offset: u64,
    total: u64,
    base: journal.Anchor,
    failure: ?anyerror = null,
};

pub const Session = struct {
    offer: Offer,
    token: [16]u8,
    value: generation.Generation,
    phase: Phase = .receiving,
    offset: u64 = 0,
    absolute_ms: i64,
    deadline_ms: atomic.Value(i64),
    valid: std.atomic.Value(bool) = .init(true),
    worker_busy: bool = false,
    failure: ?anyerror = null,

    pub fn authority(self: *Session) Authority {
        var result = self.offer.authority;
        result.permit = .{
            .io = self.value.io,
            .valid = &self.valid,
            .deadline_ms = &self.deadline_ms,
        };
        return result;
    }

    pub fn matches_image(self: *const Session) bool {
        const descriptor = self.value.descriptor orelse return false;
        return std.meta.eql(descriptor.base, self.offer.base) and
            std.mem.eql(u8, &descriptor.identity.snapshot, &self.offer.image);
    }

    fn alive(self: *Session, now: i64) bool {
        return self.authority().permit.?.allows(now);
    }

    fn status(self: *const Session) Status {
        return .{
            .token = self.token,
            .phase = self.phase,
            .offset = self.offset,
            .total = self.offer.bytes,
            .base = self.offer.base,
            .failure = self.failure,
        };
    }
};

pub const Receiver = struct {
    mutex: std.Io.Mutex = .init,
    session: ?*Session = null,
    seen_cluster: ?[16]u8 = null,
    highest_term: u64 = 0,
    idle_ms: i64 = idle_ms_default,
    life_ms: i64 = life_ms_default,

    /// The generation directory the live session is writing, which cleanup
    /// must not reap. Null when no session is open.
    pub fn storage(self: *Receiver, io: std.Io) ?[16]u8 {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        const value = self.session orelse return null;
        return value.value.meta.storage;
    }

    pub fn deinit(self: *Receiver, io: std.Io) void {
        if (self.session) |value| {
            assert(!value.worker_busy);
            self.dispose(io) catch {
                const gpa = value.value.gpa;
                value.value.deinit();
                gpa.destroy(value);
                self.session = null;
            };
        }
    }

    /// The caller validates the peer before any storage allocation. Duplicate
    /// begin calls retain the receiver's token, UUIDs and progress.
    pub fn begin(
        self: *Receiver,
        gpa: std.mem.Allocator,
        io: std.Io,
        root: []const u8,
        identity: *const meta.Meta,
        limits: *const generation.Limits,
        offer: Offer,
        now: i64,
    ) !Status {
        try offer.validate(limits.archive_bytes_max);
        if (!std.mem.eql(u8, &identity.cluster, &offer.authority.cluster)) {
            return error.SnapshotIdentityMismatch;
        }
        if (self.idle_ms <= 0 or self.life_ms < self.idle_ms) return error.InvalidSnapshotLease;
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        try self.note_term_locked(offer.authority.cluster, offer.authority.term);
        if (self.session) |value| {
            if (value.offer.same(&offer) and (value.alive(now) or value.phase == .installed)) {
                self.touch(value, now);
                return value.status();
            }
            if (value.worker_busy) {
                value.valid.store(false, .release);
                return error.SnapshotBusy;
            }
            try self.dispose(io);
        }
        const absolute = try std.math.add(i64, now, self.life_ms);
        const deadline = @min(absolute, try std.math.add(i64, now, self.idle_ms));
        const value = try gpa.create(Session);
        errdefer gpa.destroy(value);
        value.* = .{
            .offer = offer,
            .token = meta.random_uuid(io),
            .value = try generation.Generation.create(gpa, io, root, identity, limits, offer.bytes),
            .absolute_ms = absolute,
            .deadline_ms = .init(deadline),
        };
        self.session = value;
        return value.status();
    }

    pub fn append(
        self: *Receiver,
        io: std.Io,
        authority: Authority,
        token: [16]u8,
        offset: u64,
        bytes: []const u8,
        now: i64,
    ) !Status {
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        const value = try self.lookup(authority, token, now);
        if (value.phase != .receiving) return error.SnapshotGenerationNotReceiving;
        value.offset = value.value.append_chunk(offset, bytes) catch |err| {
            if (value.value.phase == .failed) {
                value.failure = err;
                value.phase = .failed;
            }
            return err;
        };
        self.touch(value, now);
        return value.status();
    }

    pub fn poll(
        self: *Receiver,
        io: std.Io,
        authority: Authority,
        token: [16]u8,
        finish: bool,
        now: i64,
    ) !Status {
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        const value = try self.lookup(authority, token, now);
        if (finish and value.phase == .receiving) {
            if (value.offset != value.offer.bytes) return error.SnapshotIncomplete;
            value.phase = .queued;
        }
        self.touch(value, now);
        return value.status();
    }

    pub fn take_work(self: *Receiver, io: std.Io, now: i64) !?*Session {
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        const value = self.session orelse return null;
        if (value.phase != .queued or !value.alive(now)) return null;
        assert(!value.worker_busy);
        value.worker_busy = true;
        value.phase = .validating;
        return value;
    }

    pub fn ready(self: *Receiver, io: std.Io, value: *Session, now: i64) !void {
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        assert(self.session == value and value.worker_busy);
        if (!value.alive(now)) return error.SnapshotLeaseExpired;
        if (!value.matches_image()) return error.SnapshotOfferMismatch;
        value.phase = .installing;
    }

    pub fn complete(self: *Receiver, io: std.Io, value: *Session, failure: ?anyerror) void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        assert(self.session == value and value.worker_busy);
        value.worker_busy = false;
        value.failure = failure;
        value.phase = if (failure == null) .installed else .failed;
        if (failure != null) value.valid.store(false, .release);
    }

    pub fn expire(self: *Receiver, io: std.Io, now: i64) !void {
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        const value = self.session orelse return;
        if (value.alive(now)) return;
        value.valid.store(false, .release);
        if (!value.worker_busy) try self.dispose(io);
    }

    pub fn note_term(self: *Receiver, io: std.Io, cluster: [16]u8, term: u64) !void {
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        try self.note_term_locked(cluster, term);
    }

    pub fn seen_term(self: *Receiver, io: std.Io, cluster: [16]u8) u64 {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        return if (std.meta.eql(self.seen_cluster, @as(?[16]u8, cluster))) self.highest_term else 0;
    }

    fn note_term_locked(self: *Receiver, cluster: [16]u8, term: u64) !void {
        if (std.meta.eql(self.seen_cluster, @as(?[16]u8, cluster))) {
            if (term < self.highest_term) return error.StaleSnapshotTerm;
        } else {
            self.seen_cluster = cluster;
            self.highest_term = 0;
        }
        self.highest_term = @max(self.highest_term, term);
        if (self.session) |value| {
            if (!std.mem.eql(u8, &value.offer.authority.cluster, &cluster) or
                term > value.offer.authority.term)
            {
                value.valid.store(false, .release);
            }
        }
    }

    fn lookup(self: *Receiver, authority: Authority, token: [16]u8, now: i64) !*Session {
        const value = self.session orelse return error.SnapshotTokenUnknown;
        if (!value.offer.authority.same(authority) or !std.mem.eql(u8, &value.token, &token)) {
            return error.SnapshotTokenUnknown;
        }
        if (!value.alive(now) and value.phase != .installed and value.phase != .failed) {
            return error.SnapshotLeaseExpired;
        }
        return value;
    }

    fn touch(self: *Receiver, value: *Session, now: i64) void {
        const deadline = std.math.add(i64, now, self.idle_ms) catch value.absolute_ms;
        value.deadline_ms.store(@min(deadline, value.absolute_ms), .release);
    }

    fn dispose(self: *Receiver, io: std.Io) !void {
        const value = self.session orelse return;
        assert(!value.worker_busy);
        value.valid.store(false, .release);
        const gpa = value.value.gpa;
        if (!value.value.may_be_selected) try value.value.discard();
        value.value.deinit();
        gpa.destroy(value);
        self.session = null;
        _ = io;
    }
};
