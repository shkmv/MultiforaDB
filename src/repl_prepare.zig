//! Prepared document effects. Caller owns Engine write/catalog/checkpoint/session locks.
//! Live DDL/security, MVCC and change-feed publication are deliberately not enabled.
const std = @import("std");
const db = @import("db.zig");
const bson = @import("bson.zig");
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

    fn changed(self: Document) bool {
        const original = if (self.before) |off| self.coll.doc_bytes(off) else "";
        return !std.mem.eql(u8, original, self.post);
    }
};
const Group = struct {
    ix: *index.Index,
    entries: std.ArrayListUnmanaged(index.Entry) = .empty,
    removals: usize = 0,
    multikey: bool = false,
};

pub const Plan = struct {
    gpa: std.mem.Allocator,
    engine: *db.Engine,
    documents: std.ArrayListUnmanaged(Document) = .empty,
    lookup: Lookup = .empty,
    unique: Lookup = .empty,
    withdrawn: std.AutoHashMapUnmanaged(u64, void) = .empty,
    groups: std.AutoArrayHashMapUnmanaged(*index.Index, Group) = .empty,
    slabs: std.AutoArrayHashMapUnmanaged(*db.Collection, usize) = .empty,
    history: ?session.Table.Prepared = null,

    pub fn init(gpa: std.mem.Allocator, engine: *db.Engine, view: outcome.View) !Plan {
        var self: Plan = .{ .gpa = gpa, .engine = engine };
        errdefer self.deinit();
        var iterator = view.operations();
        while (try iterator.next()) |operation| {
            switch (operation.action) {
                .insert, .update, .replace, .delete => {},
                else => return error.LiveCatalogOutcomeUnsupported,
            }
        }
        for (engine.sessions.rows()) |row| {
            if (row.txn_state == .open or row.busy or row.waiters != 0) {
                return error.ActiveSessionsUnsupported;
            }
        }
        iterator = view.operations();
        while (try iterator.next()) |operation| try self.prepare_operation(operation);
        try self.prepare_history(view);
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
        const uuid = coll.uuid orelse return error.InvalidCollectionIdentity;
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
                entry.before = try entry.ix.build_entries(self.gpa, coll.doc_bytes(off));
            }
        }
        return .{
            .coll = coll,
            .key = owned,
            .before = before,
            .post = if (before) |off| coll.doc_bytes(off) else "",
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
        );
    }

    fn collect(self: *Plan) !void {
        for (self.documents.items) |doc| {
            const changed = doc.changed();
            if (changed and doc.post.len != 0) {
                const slab = try self.slabs.getOrPut(self.gpa, doc.coll);
                if (!slab.found_existing) slab.value_ptr.* = 0;
                slab.value_ptr.* += doc.post.len;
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
    }
};
