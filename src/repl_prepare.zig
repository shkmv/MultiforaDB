//! Prepared document effects. Caller owns Engine write/catalog/checkpoint/session locks.
//! Live DDL/security publication is not enabled, on purpose. MVCC versions and
//! change events are published only when `Options.changes` asks for them.
const std = @import("std");
const db = @import("db.zig");
const bson = @import("bson.zig");
const feed = @import("feed.zig");
const index = @import("index.zig");
const outcome = @import("repl_outcome.zig");
const session = @import("session.zig");
const assert = @import("assert.zig").assert;

const Key = struct { owner: usize, bytes: []const u8 };
const KeyContext = struct {
    pub fn hash(_: KeyContext, key: Key) u64 {
        return std.hash.Wyhash.hash(key.owner, key.bytes);
    }
    pub fn eql(_: KeyContext, a: Key, b: Key) bool {
        return a.owner == b.owner and std.mem.eql(u8, a.bytes, b.bytes);
    }
};
const Lookup = std.HashMapUnmanaged(Key, usize, KeyContext, 80);
const Built = struct {
    ix: *index.Index,
    before: index.BuiltEntries = .{ .entries = .empty, .multikey = false },
    after: index.BuiltEntries = .{ .entries = .empty, .multikey = false },
    multikey: bool = false,
};
const Document = struct {
    coll: *db.Collection,
    key: []const u8,
    before: ?u64,
    post: []const u8,
    built: []Built,
    /// The first of this document's change events, whose sequence is the
    /// write's identity in the version index.
    first_change: ?usize = null,

    fn changed(self: Document) bool {
        const original = if (self.before) |off| self.coll.doc_bytes_raw(off) else "";
        return !std.mem.eql(u8, original, self.post);
    }
};
const Group = struct {
    ix: *index.Index,
    entries: std.ArrayListUnmanaged(index.Entry) = .empty,
    removals: usize = 0,
    multikey: bool = false,
};

pub const Options = struct {
    /// Refuse while any session is open or checked out, the library Gate's
    /// contract. A member's applier clears it: `prepare_restore` still refuses
    /// a busy or open history row, and no other row is touched.
    exclusive_sessions: bool = true,
    /// Publish one change event per operation and each changed document's
    /// prior version, as an Engine write does, so change streams and snapshot
    /// reads see an applied entry the way they see a local write. Both
    /// histories drop an item instead of failing on allocation, so publication
    /// cannot fail part way.
    changes: bool = false,
};

const Change = struct {
    verb: feed.Verb,
    db: []const u8,
    coll: []const u8,
    document_key: []const u8,
    full_document: []const u8,
    update_description: []u8,
    cluster_time: u64,
    seq: u64 = 0,
};

/// Whether every operation is a document action, the only kind a Plan prepares.
pub fn supports(view: outcome.View) !bool {
    if (view.session_update != null) return false;
    var iterator = view.operations();
    while (try iterator.next()) |operation| {
        switch (operation.action) {
            .insert, .update, .replace, .delete => {},
            else => return false,
        }
    }
    return true;
}

pub const Plan = struct {
    gpa: std.mem.Allocator,
    engine: *db.Engine,
    options: Options = .{},
    changes: std.ArrayListUnmanaged(Change) = .empty,
    documents: std.ArrayListUnmanaged(Document) = .empty,
    lookup: Lookup = .empty,
    unique: Lookup = .empty,
    withdrawn: std.AutoHashMapUnmanaged(u64, void) = .empty,
    groups: std.AutoArrayHashMapUnmanaged(*index.Index, Group) = .empty,
    slabs: std.AutoArrayHashMapUnmanaged(*db.Collection, usize) = .empty,
    history: ?session.Table.Prepared = null,

    pub fn init(gpa: std.mem.Allocator, engine: *db.Engine, view: outcome.View) !Plan {
        return init_options(gpa, engine, view, .{});
    }

    pub fn init_options(
        gpa: std.mem.Allocator,
        engine: *db.Engine,
        view: outcome.View,
        options: Options,
    ) !Plan {
        var self: Plan = .{ .gpa = gpa, .engine = engine, .options = options };
        errdefer self.deinit();
        if (!try supports(view)) return error.LiveCatalogOutcomeUnsupported;
        if (options.exclusive_sessions) for (engine.sessions.rows()) |row| {
            if (row.txn_state == .open or row.busy or row.waiters != 0) {
                return error.ActiveSessionsUnsupported;
            }
        };
        var iterator = view.operations();
        while (try iterator.next()) |operation| try self.prepare_operation(operation);
        try self.prepare_history(view);
        try self.collect();
        try self.reserve();
        return self;
    }

    /// The command owns the catalog exclusively and has staged its new namespaces.
    pub fn local(engine: *db.Engine, operations: []const outcome.Operation) !Plan {
        var self: Plan = .{
            .gpa = engine.gpa,
            .engine = engine,
            .options = .{ .exclusive_sessions = false, .changes = true },
        };
        errdefer self.deinit();
        for (operations) |operation| switch (operation.action) {
            .insert, .replace, .delete => try self.prepare_operation(operation),
            .create_collection, .create_index, .drop_collection => {},
            else => unreachable,
        };
        try self.collect();
        try self.reserve();
        return self;
    }

    pub fn deinit(self: *Plan) void {
        for (self.groups.values()) |*group| {
            group.ix.prepared_cow = false;
            self.engine.pager.release_reservation(&group.ix.hold);
            group.entries.deinit(self.gpa);
        }
        for (self.slabs.keys()) |coll| self.engine.pager.release_reservation(&coll.hold);
        for (self.documents.items) |*document| self.free_document(document);
        if (self.history) |*history| history.deinit(self.gpa);
        for (self.changes.items) |change| self.gpa.free(change.update_description);
        self.changes.deinit(self.gpa);
        self.documents.deinit(self.gpa);
        self.lookup.deinit(self.gpa);
        self.unique.deinit(self.gpa);
        self.withdrawn.deinit(self.gpa);
        self.groups.deinit(self.gpa);
        self.slabs.deinit(self.gpa);
    }

    fn free_document(self: *Plan, document: *Document) void {
        for (document.built) |*built| {
            built.before.deinit(self.gpa);
            built.after.deinit(self.gpa);
        }
        self.gpa.free(document.built);
        self.gpa.free(document.key);
    }

    fn resolve_document(self: *Plan, operation: outcome.Operation) !usize {
        const coll = self.engine.get_collection(operation.ns.db, operation.ns.coll) orelse
            return error.ReplicationCollectionMissing;
        const uuid = coll.uuid orelse if (self.engine.log.identity == null)
            @as([16]u8, @splat(0))
        else
            return error.InvalidCollectionIdentity;
        if (!std.mem.eql(u8, &uuid, &operation.collection_id)) {
            return error.CollectionIdentityMismatch;
        }
        var key = try bson.Document.parse(self.gpa, operation.key);
        defer key.deinit();
        var encoded: std.ArrayListUnmanaged(u8) = .empty;
        defer encoded.deinit(self.gpa);
        try bson.encode_key(key.get("_id").?, self.gpa, &encoded);
        const lookup: Key = .{ .owner = @intFromPtr(coll), .bytes = encoded.items };
        if (self.lookup.get(lookup)) |at| return at;
        var doc = try self.new_document(coll, encoded.items);
        errdefer self.free_document(&doc);
        const at = self.documents.items.len;
        try self.lookup.put(self.gpa, .{ .owner = lookup.owner, .bytes = doc.key }, at);
        try self.documents.append(self.gpa, doc);
        return at;
    }

    fn new_document(self: *Plan, coll: *db.Collection, key: []const u8) !Document {
        const owned = try self.gpa.dupe(u8, key);
        errdefer self.gpa.free(owned);
        const built = try self.gpa.alloc(Built, coll.indexes.items.len + 1);
        errdefer self.gpa.free(built);
        built[0] = .{ .ix = &coll.id_index };
        for (coll.indexes.items, 1..) |ix, i| built[i] = .{ .ix = ix };
        errdefer for (built) |*entry| entry.before.deinit(self.gpa);
        const before = coll.id_index.lookup_exact(key);
        if (before) |off| {
            try self.withdrawn.put(self.gpa, off, {});
            for (built) |*entry| {
                entry.before = try entry.ix.build_entries(self.gpa, try coll.doc_bytes(off));
            }
        }
        return .{
            .coll = coll,
            .key = owned,
            .before = before,
            .post = if (before) |off| try coll.doc_bytes(off) else "",
            .built = built,
        };
    }

    fn prepare_operation(self: *Plan, operation: outcome.Operation) !void {
        const at = try self.resolve_document(operation);
        const doc = &self.documents.items[at];
        if (operation.action == .insert and doc.post.len != 0) {
            return error.ReplicationDocumentExists;
        }
        if (operation.action != .insert and doc.post.len == 0) {
            return error.ReplicationDocumentMissing;
        }
        if (self.options.changes) try self.prepare_change(at, operation);
        for (doc.built) |*built| {
            if (built.ix.unique) for (built.after.entries.items) |entry| {
                assert(self.unique.remove(.{ .owner = @intFromPtr(built.ix), .bytes = entry.key }));
            };
            built.after.deinit(self.gpa);
            built.after = .{ .entries = .empty, .multikey = false };
        }
        doc.post = if (operation.action == .delete) "" else operation.post_image;
        if (doc.post.len == 0) return;
        for (doc.built) |*built| {
            built.after = try built.ix.build_entries(self.gpa, doc.post);
            built.multikey = built.multikey or built.after.multikey;
            if (built.ix.unique) try self.check_unique(built, at);
        }
    }

    /// The event an Engine write would publish for `operation`, built while the
    /// document's previous image is still the plan's: an update describes its
    /// difference from the image before it, even inside one entry.
    fn prepare_change(self: *Plan, at: usize, operation: outcome.Operation) !void {
        const doc = &self.documents.items[at];
        var description: std.ArrayListUnmanaged(u8) = .empty;
        defer description.deinit(self.gpa);
        if (operation.action == .update) {
            self.engine.build_update_description(doc.post, operation.post_image, &description) catch |err| {
                // As an Engine write does: an event without a description
                // instead of no write. Only exhaustion is worth a retry.
                if (err == error.OutOfMemory) return err;
                description.clearRetainingCapacity();
            };
        }
        try self.changes.ensureUnusedCapacity(self.gpa, 1);
        const owned = try description.toOwnedSlice(self.gpa);
        if (doc.first_change == null) doc.first_change = self.changes.items.len;
        self.changes.appendAssumeCapacity(.{
            .verb = switch (operation.action) {
                .insert => .insert,
                .update => .update,
                .replace => .replace,
                .delete => .delete,
                else => unreachable,
            },
            .db = operation.ns.db,
            .coll = operation.ns.coll,
            .document_key = operation.key,
            .full_document = switch (operation.action) {
                .insert, .replace => operation.post_image,
                else => &.{},
            },
            .update_description = owned,
            .cluster_time = operation.cluster_time,
        });
    }

    fn check_unique(self: *Plan, built: *Built, document_at: usize) !void {
        for (built.after.entries.items) |entry| {
            const key: Key = .{ .owner = @intFromPtr(built.ix), .bytes = entry.key };
            if (self.unique.contains(key)) return error.DuplicateKeyIndex;
            var iterator = built.ix.seek(entry.key);
            while (iterator.next()) |existing| {
                if (!std.mem.eql(u8, existing.key, entry.key)) break;
                if (!self.withdrawn.contains(existing.off)) return error.DuplicateKeyIndex;
            }
            try self.unique.put(self.gpa, key, document_at);
        }
    }

    fn prepare_history(self: *Plan, view: outcome.View) !void {
        const history = view.history orelse return;
        const statements = try self.gpa.alloc(session.Session.Recorded, view.statement_count);
        defer self.gpa.free(statements);
        var iterator = view.statements();
        for (statements) |*statement| statement.* = (try iterator.next()).?;
        self.history = try self.engine.sessions.prepare_restore(
            self.engine.io,
            history.session_id,
            history.txn_number,
            history.last_use_ms,
            statements,
            history.commit_reply,
            if (view.explicit_retirement) .retained else .legacy,
        );
    }

    fn collect(self: *Plan) !void {
        for (self.documents.items) |doc| {
            const changed = doc.changed();
            if (changed and doc.post.len != 0) {
                const slab = try self.slabs.getOrPut(self.gpa, doc.coll);
                if (!slab.found_existing) slab.value_ptr.* = 0;
                slab.value_ptr.* += db.record_len(doc.post.len);
            }
            for (doc.built) |built| {
                const entry = try self.groups.getOrPut(self.gpa, built.ix);
                if (!entry.found_existing) entry.value_ptr.* = .{ .ix = built.ix };
                const group = entry.value_ptr;
                group.multikey = group.multikey or built.multikey;
                if (!changed) continue;
                group.removals += built.before.entries.items.len;
                try group.entries.appendSlice(self.gpa, built.after.entries.items);
            }
        }
    }

    fn reserve(self: *Plan) !void {
        for (self.groups.values()) |*group| {
            self.engine.pager.release_reservation(&group.ix.hold);
            try group.ix.reserve_prepared(self.gpa, group.entries.items, group.removals);
        }
        for (self.slabs.keys(), self.slabs.values()) |coll, len| {
            try self.engine.reserve_resolved_slab(coll, len);
        }
        try self.engine.pager.reserve_publication_tracking();
    }

    /// No parsing, allocation, uniqueness decision or fallible I/O is permitted here.
    pub fn publish(self: *Plan) void {
        for (self.groups.values()) |*group| group.ix.prepared_cow = true;
        for (self.documents.items) |doc| {
            if (!doc.changed()) continue;
            if (doc.before) |off| {
                for (doc.built) |built| built.ix.remove_entries(&built.before, off);
                self.engine.retire_resolved_document(doc.coll, off);
            }
        }
        for (self.groups.values()) |*group| {
            if (group.multikey) group.ix.multikey = true;
        }
        for (self.documents.items) |*doc| {
            if (!doc.changed() or doc.post.len == 0) continue;
            const off = self.engine.publish_resolved_document(doc.coll, doc.post);
            for (doc.built) |*built| built.ix.insert_entries(&built.after, off);
        }
        if (self.history) |*history| self.engine.sessions.publish_prepared(history);
        if (self.options.changes) self.publish_changes();
    }

    /// Events in operation order, then one version per changed document under
    /// its first event's sequence: no reader can hold a snapshot between two
    /// events of one entry, since the whole entry publishes under the catalog.
    fn publish_changes(self: *Plan) void {
        const engine = self.engine;
        const wall_ms = std.Io.Timestamp.now(engine.io, .real).toMilliseconds();
        for (self.changes.items) |*change| {
            change.seq = engine.feed.publish(engine.io, .{
                .verb = change.verb,
                .db = change.db,
                .coll = change.coll,
                .document_key = change.document_key,
                .full_document = change.full_document,
                .update_description = change.update_description,
                .cluster_time = change.cluster_time,
                .wall_ms = wall_ms,
            });
        }
        for (self.documents.items) |doc| {
            if (!doc.changed()) continue;
            const change = self.changes.items[doc.first_change.?];
            engine.doc_versions.note(engine.io, change.db, change.coll, doc.key, change.seq, doc.before);
        }
        engine.note_checkpoint();
    }
};
