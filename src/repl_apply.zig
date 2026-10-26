//! Serialized local apply, not a topology, command resolver or quorum layer.
//! Only resolved document operations/history are accepted. See recovery review §9.
//! `append_apply` journals and applies (the library API); `apply_durable` applies
//! an entry a replica set member already holds in its journal (the member's
//! applier, docs/P4_CLUSTER_DESIGN_REVIEW.md §8).
const std = @import("std");
const db = @import("db.zig");
const ledger_mod = @import("repl_ledger.zig");
const journal = @import("repl_journal.zig");
const outcome = @import("repl_outcome.zig");
const redo = @import("repl_redo.zig");
const prepare = @import("repl_prepare.zig");
const materialization = @import("materialization.zig");
const assert = @import("assert.zig").assert;

pub const Gate = struct {
    engine: *db.Engine,
    ledger: *ledger_mod.Ledger,
    gpa: std.mem.Allocator,
    identity: materialization.Identity,
    payload: []u8,
    scratch: []u8,
    output: []u8,

    /// Engine/ledger outlive this handle, are not moved, and have one serialized owner.
    pub fn init(gpa: std.mem.Allocator, engine: *db.Engine, ledger: *ledger_mod.Ledger) !Gate {
        try validate_engine(engine, ledger);
        if (!std.meta.eql(engine.applied.position, ledger.journal.durable) or
            !std.meta.eql(engine.applied, try ledger.journal.anchor(engine.applied.position.index)))
        {
            return error.AppliedAnchorMismatch;
        }
        return init_buffers(gpa, engine, ledger);
    }

    /// For a member whose journal may run ahead of its Engine: entries it has
    /// received and not yet applied. The caller serializes ledger access.
    pub fn init_durable(gpa: std.mem.Allocator, engine: *db.Engine, ledger: *ledger_mod.Ledger) !Gate {
        try validate_engine(engine, ledger);
        if (engine.applied.position.index > ledger.journal.durable.index or
            !std.meta.eql(engine.applied, try ledger.journal.anchor(engine.applied.position.index)))
        {
            return error.AppliedAnchorMismatch;
        }
        return init_buffers(gpa, engine, ledger);
    }

    fn validate_engine(engine: *db.Engine, ledger: *ledger_mod.Ledger) !void {
        if (!engine.log.redo_enabled or engine.restoring or engine.recovery_context != null) {
            return error.RecoveryEngineRequired;
        }
        _ = try ledger.snapshot();
        const identity = engine.log.identity orelse return error.InvalidMaterializationIdentity;
        if (!std.mem.eql(u8, &identity.cluster, &ledger.journal.identity.cluster) or
            !std.mem.eql(u8, &identity.member, &ledger.journal.identity.member))
        {
            return error.MaterializationIdentityMismatch;
        }
        if (engine.replication_fenced) return error.EngineFenced;
    }

    fn init_buffers(gpa: std.mem.Allocator, engine: *db.Engine, ledger: *ledger_mod.Ledger) !Gate {
        const identity = engine.log.identity.?;
        const payload = try gpa.alloc(u8, ledger.journal.payload_bytes_max);
        errdefer gpa.free(payload);
        const scratch = try gpa.alloc(u8, journal.payload_bytes_limit);
        errdefer gpa.free(scratch);
        const output = try gpa.alloc(u8, payload.len + redo.header_len);
        return .{
            .engine = engine,
            .ledger = ledger,
            .gpa = gpa,
            .identity = identity,
            .payload = payload,
            .scratch = scratch,
            .output = output,
        };
    }

    pub fn deinit(self: *Gate) void {
        self.gpa.free(self.output);
        self.gpa.free(self.scratch);
        self.gpa.free(self.payload);
    }

    /// Drain compliant readers/writers/checkpoints before the owner changes journal branches.
    pub fn fence(self: *Gate) !void {
        const engine = self.engine;
        try engine.rwlock.lock(engine.io);
        defer engine.rwlock.unlock(engine.io);
        try engine.checkpoint_lock.lock(engine.io);
        defer engine.checkpoint_lock.unlock(engine.io);
        try engine.catalog_lock.lock(engine.io);
        defer engine.catalog_lock.unlock(engine.io);
        engine.replication_fenced = true;
    }

    /// Returns a LOCAL durable/published anchor. It never promises majority acknowledgment.
    pub fn append_apply(
        self: *Gate,
        position: journal.Position,
        kind: journal.Kind,
        payload: []const u8,
    ) !journal.Anchor {
        const engine = self.engine;
        try engine.lock();
        defer engine.unlock();
        try engine.checkpoint_lock.lock(engine.io);
        defer engine.checkpoint_lock.unlock(engine.io);
        try engine.lock_catalog(true);
        defer engine.unlock_catalog(true);
        try engine.sessions.mutex.lock(engine.io);
        defer engine.sessions.mutex.unlock(engine.io);
        self.validate_bound() catch |err| {
            engine.replication_fenced = true;
            return err;
        };
        if (payload.len > self.payload.len) return error.InvalidPayloadSize;
        // Retained across all I/O suspensions; caller/journal scratch cannot change it.
        const owned = self.payload[0..payload.len];
        std.mem.copyForwards(u8, owned, payload);
        const view = try outcome.open(kind, owned, self.scratch);
        if (std.meta.eql(position, engine.applied.position)) {
            const retained = try self.ledger.journal.read(position.index);
            if (retained.kind != kind or !std.mem.eql(u8, retained.payload, owned)) {
                return error.RedoJournalMismatch;
            }
            return engine.applied;
        }
        const saved = try self.ledger.snapshot();
        if (position.term != saved.state.current_term) return error.StaleJournalTerm;
        const anchor = try self.ledger.journal.preview_append(position, kind, owned);
        const seq = std.math.add(u64, engine.seq, 1) catch return error.RedoSequenceExhausted;
        const bytes = try redo.encode(
            self.output,
            self.identity.generation,
            anchor,
            kind,
            owned,
            self.scratch,
        );
        var plan = try prepare.Plan.init(self.gpa, engine, view);
        defer plan.deinit();
        try engine.log.reserve_redo(bytes.len);
        self.persist(position, kind, owned, bytes, seq) catch |err| {
            engine.replication_fenced = true;
            return err;
        };
        plan.publish();
        engine.clock.mutex.lockUncancelable(engine.io);
        engine.clock.restore(view.cluster_time);
        engine.clock.mutex.unlock(engine.io);
        engine.seq = seq;
        engine.committed_seq = seq;
        engine.last_write_seq = seq;
        engine.feed.continue_after(engine.io, seq);
        engine.applied = anchor;
        return anchor;
    }

    /// Apply the entry at `anchor`, which the caller has already made durable in
    /// its journal and read back from it, as the next one after `engine.applied`.
    /// Everything is prepared before the redo record is written, so an error
    /// with the Engine unfenced changed nothing and the same call may be retried;
    /// a fenced Engine means the redo record's persistence failed. Unlike
    /// `append_apply` it publishes MVCC versions and change events, and it
    /// tolerates sessions other clients hold: a member is serving reads.
    pub fn apply_durable(
        self: *Gate,
        anchor: journal.Anchor,
        kind: journal.Kind,
        payload: []const u8,
    ) !void {
        const engine = self.engine;
        try engine.lock();
        defer engine.unlock();
        try engine.checkpoint_lock.lock(engine.io);
        defer engine.checkpoint_lock.unlock(engine.io);
        try engine.lock_catalog(true);
        defer engine.unlock_catalog(true);
        try engine.sessions.mutex.lock(engine.io);
        defer engine.sessions.mutex.unlock(engine.io);
        const identity = engine.log.identity orelse return error.MaterializationIdentityMismatch;
        if (!engine.log.redo_enabled or !std.meta.eql(identity, self.identity)) {
            return error.MaterializationIdentityMismatch;
        }
        if (anchor.position.index != engine.applied.position.index + 1) return error.RedoGap;
        if (engine.seq != engine.committed_seq) return error.UncommittedEngineSequence;
        if (payload.len > self.payload.len) return error.InvalidPayloadSize;
        const owned = self.payload[0..payload.len];
        std.mem.copyForwards(u8, owned, payload);
        const view = try outcome.open(kind, owned, self.scratch);
        const seq = std.math.add(u64, engine.seq, 1) catch return error.RedoSequenceExhausted;
        const bytes = try redo.encode(
            self.output,
            self.identity.generation,
            anchor,
            kind,
            owned,
            self.scratch,
        );
        var plan = try prepare.Plan.init_options(self.gpa, engine, view, .{
            .exclusive_sessions = false,
            .changes = true,
        });
        defer plan.deinit();
        try engine.log.reserve_redo(bytes.len);
        persist_redo(engine, bytes, seq) catch |err| {
            engine.replication_fenced = true;
            return err;
        };
        plan.publish();
        engine.clock.advance(engine.io, view.cluster_time);
        engine.seq = seq;
        engine.committed_seq = seq;
        engine.applied = anchor;
    }

    fn persist_redo(engine: *db.Engine, bytes: []const u8, seq: u64) !void {
        try engine.log_lock.lock(engine.io);
        defer engine.log_lock.unlock(engine.io);
        try engine.log.append_redo(bytes, seq);
        try engine.log.sync();
    }

    fn validate_bound(self: *Gate) !void {
        const engine = self.engine;
        _ = try self.ledger.snapshot();
        const identity = engine.log.identity orelse return error.MaterializationIdentityMismatch;
        if (!engine.log.redo_enabled or !std.meta.eql(identity, self.identity)) {
            return error.MaterializationIdentityMismatch;
        }
        const applied = try self.ledger.journal.anchor(engine.applied.position.index);
        if (!std.meta.eql(engine.applied.position, self.ledger.journal.durable) or
            !std.meta.eql(self.ledger.journal.durable, self.ledger.journal.tail.position) or
            !std.meta.eql(engine.applied, applied))
        {
            engine.replication_fenced = true;
            return error.AppliedAnchorMismatch;
        }
        if (engine.seq != engine.committed_seq) return error.UncommittedEngineSequence;
    }

    fn persist(
        self: *Gate,
        position: journal.Position,
        kind: journal.Kind,
        payload: []const u8,
        bytes: []const u8,
        seq: u64,
    ) !void {
        try self.ledger.append(position, kind, payload);
        try self.ledger.sync();
        assert(self.ledger.journal.durable.index == position.index);
        const actual: journal.Anchor = .{
            .position = self.ledger.journal.tail.position,
            .checksum = self.ledger.journal.tail.checksum,
        };
        if (!std.meta.eql(actual, redo.read_anchor(bytes[32..56]))) {
            return error.JournalChangedDuringApply;
        }
        try persist_redo(self.engine, bytes, seq);
    }

    /// Protect a multi-namespace read and history inspection through publication/fencing.
    pub fn read_lock(self: *Gate) !void {
        try self.engine.lock_read();
        errdefer self.engine.unlock_read();
        try self.engine.lock_catalog(false);
        errdefer self.engine.unlock_catalog(false);
        try self.engine.sessions.mutex.lock(self.engine.io);
    }

    pub fn read_unlock(self: *Gate) void {
        self.engine.sessions.mutex.unlock(self.engine.io);
        self.engine.unlock_catalog(false);
        self.engine.unlock_read();
    }
};
