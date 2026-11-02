//! Journal-bound startup recovery. No live publication or peer serving is enabled.
//! The Engine remains private and fallible until its entire durable journal prefix is applied.
const std = @import("std");
const db = @import("db.zig");
const bson = @import("bson.zig");
const storage = @import("storage.zig");
const ledger_mod = @import("repl_ledger.zig");
const journal = @import("repl_journal.zig");
const outcome = @import("repl_outcome.zig");
const redo = @import("repl_redo.zig");
const materialization = @import("materialization.zig");
const scram = @import("scram.zig");
const session = @import("session.zig");
const assert = @import("assert.zig").assert;
const snapshot = @import("repl_snapshot.zig");
const snapshot_engine = @import("repl_snapshot_engine.zig");
const repl_sessions = @import("repl_sessions.zig");

pub const Options = struct {
    /// Only the protected-prefix builder may use disposable reconstruction.
    snapshot_builder: bool = false,
    session_capacity: u32 = session.default_capacity,
    session_budget_bytes: u64 = session.default_budget_bytes,
    /// Borrowed for opening only, consumed before a Context can outlive it.
    snapshot_reader: ?*snapshot.Reader = null,
};

pub const Context = struct {
    ledger: *ledger_mod.Ledger,
    generation: [16]u8,
    durable: journal.Position,
    scratch: []u8,
    output: []u8,
    watermark_seq: u64 = 0,
    options: Options,
    state_generation: u64,

    pub fn init(
        gpa: std.mem.Allocator,
        ledger: *ledger_mod.Ledger,
        identity: materialization.Identity,
        options: Options,
    ) !Context {
        const saved = try ledger.snapshot();
        if (options.snapshot_builder and ledger.journal.prefix_end == null) {
            return error.SnapshotSourceNotReadOnly;
        }
        if (options.snapshot_builder and
            (!std.meta.eql(saved.state.committed, ledger.journal.protected) or
                !std.meta.eql(saved.state.committed.position, ledger.journal.tail.position) or
                saved.state.committed.checksum != ledger.journal.tail.checksum))
        {
            return error.SnapshotNotCommitted;
        }
        try identity.validate();
        if (options.session_capacity == 0 or options.session_budget_bytes == 0 or
            options.session_capacity > session.default_capacity or
            options.session_budget_bytes > session.default_budget_bytes)
        {
            return error.InvalidRecoveryOptions;
        }
        if (!std.mem.eql(u8, &identity.cluster, &ledger.journal.identity.cluster) or
            !std.mem.eql(u8, &identity.member, &ledger.journal.identity.member))
        {
            return error.MaterializationIdentityMismatch;
        }
        if (!std.meta.eql(ledger.journal.durable, ledger.journal.tail.position)) {
            return error.UndurableJournalTail;
        }
        const scratch = try gpa.alloc(u8, journal.payload_bytes_limit);
        errdefer gpa.free(scratch);
        const output = if (options.snapshot_builder)
            try gpa.alloc(u8, 0)
        else
            try gpa.alloc(u8, ledger.journal.buffer.len + redo.header_len);
        return .{
            .ledger = ledger,
            .generation = identity.generation,
            .durable = ledger.journal.durable,
            .scratch = scratch,
            .output = output,
            .options = options,
            .state_generation = saved.generation,
        };
    }

    pub fn deinit(self: *Context, gpa: std.mem.Allocator) void {
        gpa.free(self.output);
        gpa.free(self.scratch);
    }

    pub fn validate_applied(self: *Context, anchor: journal.Anchor) !void {
        if (anchor.position.index > self.durable.index) return error.AppliedAheadOfJournal;
        const actual = try self.ledger.journal.anchor(anchor.position.index);
        if (!std.meta.eql(actual, anchor)) return error.AppliedAnchorMismatch;
    }

    /// A fresh private materialization starts at the installed snapshot base,
    /// never at an invented genesis when that prefix has been retired.
    pub fn restore_base(self: *Context, engine: *db.Engine) !void {
        const borrowed_reader = self.options.snapshot_reader;
        self.options.snapshot_reader = null;
        const base = self.ledger.journal.base;
        if (engine.applied.position.index >= base.position.index) return;
        const reader = borrowed_reader orelse return error.SnapshotRequired;
        if (!std.meta.eql(reader.descriptor.base, base)) return error.SnapshotAnchorMismatch;
        try snapshot_engine.restore(engine, reader, self.scratch);
    }

    pub fn replay(ctx: *anyopaque, record: storage.Record, bytes: []const u8) !void {
        const engine: *db.Engine = @ptrCast(@alignCast(ctx));
        const self = engine.recovery_context orelse return error.MissingRecoveryContext;
        if (engine.log.snapshot_builder) return error.SnapshotBuilderOnly;
        const view = try redo.open(bytes, self.generation, self.scratch);
        const base = self.ledger.journal.base;
        if (base.position.index > 0 and view.anchor.position.index <= base.position.index) {
            if (record.seq > self.watermark_seq or
                engine.applied.position.index < base.position.index)
            {
                return error.AppliedSequenceMismatch;
            }
            if (view.anchor.position.term > base.position.term) return error.AppliedAnchorMismatch;
            if (view.anchor.position.index == base.position.index and
                !std.meta.eql(view.anchor, base))
            {
                return error.AppliedAnchorMismatch;
            }
            // A durable snapshot/checkpoint covers these effects. Their exact
            // old journal entries were retired, so do not require them back.
            return;
        }
        try self.validate_applied(view.anchor);
        const retained = try self.ledger.journal.read(view.anchor.position.index);
        if (retained.kind != view.kind or !std.mem.eql(u8, retained.payload, view.payload)) {
            return error.RedoJournalMismatch;
        }
        if (record.seq <= self.watermark_seq) {
            if (view.anchor.position.index > engine.applied.position.index) {
                return error.AppliedSequenceMismatch;
            }
            return;
        }
        if (record.seq <= engine.seq) return error.InvalidRedoSequence;
        engine.seq = record.seq;
        if (std.meta.eql(view.anchor, engine.applied)) return;
        try self.apply(engine, view.anchor, view.kind, view.payload);
    }

    pub fn finish(self: *Context, engine: *db.Engine) !void {
        if (engine.log.snapshot_builder != self.options.snapshot_builder) {
            return error.InvalidRecoveryOptions;
        }
        // Drop a torn suffix before adopting or replacing it. A shorter new
        // frame must not leave the old suffix behind it on the next reopen.
        if (!engine.log.snapshot_builder) {
            if (try engine.log.file.length(engine.io) != engine.log.end_pos) {
                try engine.log.file.setLength(engine.io, engine.log.end_pos);
            }
            // Complete native frames are adopted only after successful fsync.
            try engine.log.sync();
        } else if (!engine.restoring or engine.pager.loaded.generation != 0 or
            engine.committed_seq != 0 or engine.log.end_pos != engine.log.header_bytes or
            try engine.log.file.length(engine.io) != engine.log.header_bytes)
        {
            return error.SnapshotTargetNotEmpty;
        }
        var suffix: RecoverySuffix = .{ .context = self, .engine = engine };
        try self.ledger.journal.replay_after(engine.applied, &suffix, RecoverySuffix.apply);
        const saved = try self.ledger.snapshot();
        if (!std.meta.eql(self.durable, self.ledger.journal.durable) or
            !std.meta.eql(self.durable, self.ledger.journal.tail.position) or
            saved.generation != self.state_generation)
        {
            return error.JournalChangedDuringRecovery;
        }
        assert(engine.applied.position.index == self.durable.index);
        engine.last_write_seq = engine.seq;
        engine.feed.continue_after(engine.io, engine.seq);
        if (self.options.snapshot_builder) _ = try engine.recycle_snapshot_pages(true);
    }

    /// Persist one journal entry's redo record, then apply it. Startup recovery
    /// and a running member's applier share it; a running caller holds the
    /// catalog exclusively, so readers see the whole outcome or none of it.
    pub fn redo_entry(
        self: *Context,
        engine: *db.Engine,
        anchor: journal.Anchor,
        kind: journal.Kind,
        payload: []const u8,
    ) !void {
        if (engine.log.snapshot_builder) return error.SnapshotBuilderOnly;
        if (anchor.position.index != engine.applied.position.index + 1) return error.RedoGap;
        if (kind.carries_outcome()) {
            const view = try outcome.open(kind, payload, self.scratch);
            if (view.session_update) |update| {
                return self.redo_session_update(engine, anchor, kind, payload, update);
            }
        }
        try self.preflight(kind, payload);
        const bytes = try redo.encode(
            self.output,
            self.generation,
            anchor,
            kind,
            payload,
            self.scratch,
        );
        try engine.append_redo(bytes);
        try self.apply(engine, anchor, kind, payload);
    }

    fn redo_session_update(
        self: *Context,
        engine: *db.Engine,
        anchor: journal.Anchor,
        kind: journal.Kind,
        payload: []const u8,
        update: repl_sessions.Update,
    ) !void {
        try engine.sessions.mutex.lock(engine.io);
        defer engine.sessions.mutex.unlock(engine.io);
        try self.redo_session_update_locked(engine, anchor, kind, payload, update);
    }

    /// Caller owns the cluster gate (or a private Engine) and session mutex
    /// from validation until publication. The journal entry is already durable.
    pub fn redo_session_update_locked(
        self: *Context,
        engine: *db.Engine,
        anchor: journal.Anchor,
        kind: journal.Kind,
        payload: []const u8,
        update: repl_sessions.Update,
    ) !void {
        if (engine.log.snapshot_builder) return error.SnapshotBuilderOnly;
        if (anchor.position.index != engine.applied.position.index + 1) return error.RedoGap;
        if (update.mode == .retire) try engine.sessions.validate_retirement(update.ids);
        const bytes = try redo.encode(
            self.output,
            self.generation,
            anchor,
            kind,
            payload,
            self.scratch,
        );
        try engine.reserve_redo(bytes.len);
        engine.append_redo(bytes) catch |err| {
            engine.replication_fenced = true;
            return err;
        };
        publish_session_update(engine, anchor, update);
    }

    /// The leader's half of `redo_entry`: its memory already holds the outcome
    /// (captured as it was published), so only the redo record and the applied
    /// anchor are owed.
    pub fn record_applied(
        self: *Context,
        engine: *db.Engine,
        anchor: journal.Anchor,
        kind: journal.Kind,
        payload: []const u8,
    ) !void {
        if (engine.log.snapshot_builder) return error.SnapshotBuilderOnly;
        if (anchor.position.index != engine.applied.position.index + 1) return error.RedoGap;
        const bytes = try redo.encode(
            self.output,
            self.generation,
            anchor,
            kind,
            payload,
            self.scratch,
        );
        try engine.append_redo(bytes);
        engine.applied = anchor;
    }

    fn preflight(self: *Context, kind: journal.Kind, payload: []const u8) !void {
        if (!kind.carries_outcome()) return;
        const view = try outcome.open(kind, payload, self.scratch);
        var operations = view.operations();
        while (try operations.next()) |operation| {
            if (operation.action == .create_collection and
                !std.mem.eql(u8, operation.detail, &.{ 5, 0, 0, 0, 0 }))
            {
                return error.UnsupportedReplicationCollectionOptions;
            }
            if (operation.action == .create_index) {
                var fixed = std.heap.FixedBufferAllocator.init(self.scratch);
                try check_index_options(fixed.allocator(), operation.detail);
            }
        }
    }

    fn apply(
        self: *Context,
        engine: *db.Engine,
        anchor: journal.Anchor,
        kind: journal.Kind,
        payload: []const u8,
    ) !void {
        if (anchor.position.index != engine.applied.position.index + 1) return error.RedoGap;
        try self.preflight(kind, payload);
        if (!kind.carries_outcome()) {
            engine.applied = anchor;
            return;
        }
        const view = try outcome.open(kind, payload, self.scratch);
        if (view.session_update) |update| {
            try engine.sessions.mutex.lock(engine.io);
            defer engine.sessions.mutex.unlock(engine.io);
            if (update.mode == .retire) try engine.sessions.validate_retirement(update.ids);
            publish_session_update(engine, anchor, update);
            return;
        }
        assert(!engine.replaying_outcome);
        engine.replaying_outcome = true;
        defer engine.replaying_outcome = false;
        var operations = view.operations();
        while (try operations.next()) |operation| try apply_operation(engine, operation);
        try restore_history(engine, view);
        engine.clock.advance(engine.io, view.cluster_time);
        engine.applied = anchor;
        // A running Engine's write sequence is the feed's, advanced by each
        // publication; startup has no feed events and tracks the WAL instead.
        if (engine.restoring) engine.last_write_seq = engine.seq;
    }

    fn reconstruct(
        self: *Context,
        engine: *db.Engine,
        anchor: journal.Anchor,
        kind: journal.Kind,
        payload: []const u8,
    ) !void {
        if (!self.options.snapshot_builder or !engine.log.snapshot_builder or
            !engine.restoring or engine.recovery_context != self or
            self.ledger.journal.prefix_end == null)
        {
            return error.RecoveryOnly;
        }
        // Preserve the durable reconstruction's logical sequence without
        // claiming a native fsync. Any failure discards this whole scratch job.
        engine.seq = std.math.add(u64, engine.seq, 1) catch return error.RedoSequenceExhausted;
        try self.apply(engine, anchor, kind, payload);
        assert(engine.committed_seq == 0);
        _ = try engine.recycle_snapshot_pages(false);
    }
};

/// Recovery owns the journal while this callback persists/applies each entry.
/// Its payload stays borrowed until redo_entry finishes, before the next read.
const RecoverySuffix = struct {
    context: *Context,
    engine: *db.Engine,

    fn apply(context: *anyopaque, entry: journal.Entry) !void {
        const self: *RecoverySuffix = @ptrCast(@alignCast(context));
        const anchor: journal.Anchor = .{ .position = entry.position, .checksum = entry.checksum };
        if (self.context.options.snapshot_builder) {
            try self.context.reconstruct(self.engine, anchor, entry.kind, entry.payload);
        } else try self.context.redo_entry(self.engine, anchor, entry.kind, entry.payload);
    }
};

/// Every fallible check and the whole native redo precede this publication.
/// The caller retains the session mutex across both halves.
fn publish_session_update(
    engine: *db.Engine,
    anchor: journal.Anchor,
    update: repl_sessions.Update,
) void {
    assert(anchor.position.index == engine.applied.position.index + 1);
    switch (update.mode) {
        .touch => engine.sessions.touch_durable(update.ids, update.wall_ms),
        .retire => engine.sessions.retire_durable(update.ids),
    }
    engine.clock.advance(engine.io, update.cluster_time);
    engine.applied = anchor;
    if (engine.restoring) engine.last_write_seq = engine.seq;
    assert(std.meta.eql(engine.applied, anchor));
}

/// Snapshots share resolved operation application, but may only populate a
/// private restoring Engine. The archive decoder validates the outcome first.
pub fn apply_snapshot_operation(engine: *db.Engine, operation: outcome.Operation) !void {
    if (!engine.restoring or !engine.replaying_outcome) return error.RecoveryOnly;
    try apply_operation(engine, operation);
}

/// The index options every member can rebuild exactly. The leader checks them
/// before publishing an index, so no follower is ever handed one it must refuse.
pub fn check_index_options(gpa: std.mem.Allocator, spec: []const u8) !void {
    var doc = try bson.Document.parse(gpa, spec);
    defer doc.deinit();
    for (doc.pairs) |pair| {
        var supported = false;
        for ([_][]const u8{
            "v",                  "name",                    "key", "unique", "sparse",
            "expireAfterSeconds", "partialFilterExpression",
        }) |name| {
            supported = supported or std.mem.eql(u8, pair.key, name);
        }
        if (!supported) return error.UnsupportedReplicationIndexOption;
    }
}

fn collection(engine: *db.Engine, operation: outcome.Operation) !*db.Collection {
    const coll = engine.get_collection(operation.ns.db, operation.ns.coll) orelse
        return error.ReplicationCollectionMissing;
    const uuid = coll.uuid orelse return error.InvalidCollectionIdentity;
    if (!std.mem.eql(u8, &uuid, &operation.collection_id)) return error.CollectionIdentityMismatch;
    return coll;
}

fn apply_operation(engine: *db.Engine, operation: outcome.Operation) !void {
    switch (operation.action) {
        .create_collection => try engine.restore_resolved_collection(
            operation.ns.db,
            operation.ns.coll,
            operation.collection_id,
        ),
        .insert, .update, .replace, .delete => try apply_document(engine, operation),
        .drop_collection => {
            _ = try collection(engine, operation);
            if (!try engine.drop_collection(operation.ns.db, operation.ns.coll)) {
                return error.ReplicationCollectionMissing;
            }
        },
        .rename_collection => try apply_rename(engine, operation),
        .create_index, .drop_index => try apply_index(engine, operation),
        .drop_database => {
            if (!try engine.drop_database(operation.ns.db)) return error.ReplicationDatabaseMissing;
        },
        .user_upsert, .user_drop => try apply_user(engine, operation),
    }
}

fn apply_document(engine: *db.Engine, operation: outcome.Operation) !void {
    const coll = try collection(engine, operation);
    var key = try bson.Document.parse(engine.gpa, operation.key);
    defer key.deinit();
    var encoded: std.ArrayListUnmanaged(u8) = .empty;
    defer encoded.deinit(engine.gpa);
    try bson.encode_key(key.get("_id").?, engine.gpa, &encoded);
    const exists = coll.id_index.lookup_exact(encoded.items) != null;
    if (operation.action == .insert and exists) return error.ReplicationDocumentExists;
    if (operation.action != .insert and !exists) return error.ReplicationDocumentMissing;
    engine.clock.advance(engine.io, operation.cluster_time);
    if (operation.action == .delete) {
        if (!try engine.remove_by_id_key(operation.ns.db, operation.ns.coll, encoded.items)) {
            return error.ReplicationDocumentMissing;
        }
        return;
    }
    var post = try bson.Document.parse(engine.gpa, operation.post_image);
    defer post.deinit();
    var gen = bson.ObjectIdGen.init(engine.io);
    switch (operation.action) {
        .insert => try engine.insert(operation.ns.db, operation.ns.coll, &post, &gen),
        // An update is applied as one so a follower's change stream reports
        // it as the leader's did; the bytes are the post-image either way.
        .update => _ = try engine.update_in_place(operation.ns.db, operation.ns.coll, &post, &gen),
        else => _ = try engine.replace(operation.ns.db, operation.ns.coll, &post, &gen),
    }
}

fn apply_rename(engine: *db.Engine, operation: outcome.Operation) !void {
    _ = try collection(engine, operation);
    const target = engine.get_collection(operation.to.db, operation.to.coll);
    const replacing = materialization.uuid_valid(operation.replaced_id);
    if ((target != null) != replacing) return error.RenameTargetMismatch;
    if (target) |coll| {
        const uuid = coll.uuid orelse return error.InvalidCollectionIdentity;
        if (!std.mem.eql(u8, &uuid, &operation.replaced_id)) return error.RenameTargetMismatch;
    }
    try engine.rename_collection(
        operation.ns.db,
        operation.ns.coll,
        operation.to.db,
        operation.to.coll,
        replacing,
    );
}

fn apply_index(engine: *db.Engine, operation: outcome.Operation) !void {
    const coll = try collection(engine, operation);
    var spec = try bson.Document.parse(engine.gpa, operation.detail);
    defer spec.deinit();
    if (operation.action == .create_index) {
        if (coll.find_index(spec.get("name").?.string) != null) return error.ReplicationIndexExists;
        _ = try engine.create_index(operation.ns.db, operation.ns.coll, &spec);
    } else {
        const name = spec.get("name").?.string;
        if (!try engine.drop_index(operation.ns.db, operation.ns.coll, name)) {
            return error.ReplicationIndexMissing;
        }
    }
}

fn apply_user(engine: *db.Engine, operation: outcome.Operation) !void {
    if (operation.action == .user_drop) {
        if (!try engine.drop_user(operation.ns.db, operation.ns.coll)) {
            return error.ReplicationUserMissing;
        }
        return;
    }
    var doc = try bson.Document.parse(engine.gpa, operation.detail);
    defer doc.deinit();
    const salt = doc.get("salt").?.binary.data;
    const stored = doc.get("storedKey").?.binary.data;
    const server = doc.get("serverKey").?.binary.data;
    const roles = doc.get("roles").?.binary.data;
    var credential: scram.Credential = .{
        .iterations = @intCast(doc.get("iterations").?.int32),
        .mechanism = .sha256,
        .salt_len = @intCast(salt.len),
        .key_len = @intCast(stored.len),
    };
    @memcpy(credential.salt[0..salt.len], salt);
    @memcpy(credential.stored_key[0..stored.len], stored);
    @memcpy(credential.server_key[0..server.len], server);
    if (engine.users.credential(engine.io, operation.ns.db, operation.ns.coll) == null) {
        try engine.create_user(operation.ns.db, operation.ns.coll, credential, roles);
    } else try engine.update_user(operation.ns.db, operation.ns.coll, credential, roles);
}

fn restore_history(engine: *db.Engine, view: outcome.View) !void {
    const history = view.history orelse return;
    const statements = try engine.gpa.alloc(session.Session.Recorded, view.statement_count);
    defer engine.gpa.free(statements);
    var iterator = view.statements();
    for (statements) |*statement| statement.* = (try iterator.next()).?;
    try engine.sessions.restore_replicated(
        engine.io,
        history.session_id,
        history.txn_number,
        history.last_use_ms,
        statements,
        history.commit_reply,
        if (view.explicit_retirement) .retained else .legacy,
    );
}
