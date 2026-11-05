//! Which version of a document a snapshot should read.
//!
//! **Out of band, because the record format has no room**
//! (`docs/M4_5_MVCC_DESIGN_REVIEW.md` §2): a stored document *is* its BSON, with
//! the length read from its own prefix at the offset, so there is nowhere to put
//! a version stamp or a pointer to a predecessor. What the engine does already
//! have is the predecessor itself -- a replace writes the new document at a new
//! offset and leaves the old bytes where they are until a rebuild or a window
//! reclamation takes them. The versions exist; this names them.
//!
//! An entry says: *at* this write sequence, the document's offset *was* that.
//! A reader at snapshot R therefore wants the oldest entry whose seq is above R
//! -- that write happened after R, so what R sees is what the document was
//! before it. `null` is a real answer and means the document did not exist yet.
//!
//! **Only recently-changed documents are in here, and that is the whole bound.**
//! An `_id` absent from the index has not changed since the window began, so the
//! current version is right for every snapshot in the window. A collection
//! nobody writes to costs nothing, which is the constraint PLAN amendment A3
//! exists for: M0 removed a per-document hashmap because 64-100 bytes *per
//! document* was the wrong shape, and re-introducing one would undo it.
const std = @import("std");
const assert_mod = @import("assert.zig");
const assert_msg = assert_mod.assert_msg;

/// How many superseded versions one document may accumulate before the oldest
/// are forgotten. A workload that rewrites one document furiously would
/// otherwise build an unbounded chain for it while the rest of the index stays
/// empty -- the review names that in §7, and the bound turns it into
/// `SnapshotTooOld` for the readers that care, which is the right failure.
pub const max_chain: usize = 64;

/// How many documents the index tracks. The window, in the review's terms: a
/// snapshot older than what is retained cannot be served, and saying so is the
/// answer rather than serving the present under its name. Past it the documents
/// written longest ago are forgotten first (`evict_oldest`).
pub const max_documents: usize = 4096;

/// One superseded version: at `seq`, this document's offset *was* `off`.
const Version = struct {
    seq: u64,
    /// `null` means it did not exist before that write -- an insert's
    /// predecessor, and the reason a reader can be told "not there" rather than
    /// shown a document from its future.
    off: ?u64,
};

/// What a snapshot read resolves to.
pub const Resolved = union(enum) {
    /// The document has not changed since the window began, so whatever the
    /// index scan found is right.
    current,
    /// Read this offset instead.
    older: u64,
    /// The document did not exist at that snapshot.
    absent,
    /// The snapshot is older than the retained history: refuse rather than
    /// answer from the present.
    too_old,
};

pub const Index = struct {
    gpa: std.mem.Allocator,
    /// A **leaf**, like the clock's and the feed's: nothing else is taken while
    /// it is held. It is needed because two collections are written
    /// concurrently and their collection locks do not exclude each other -- so
    /// `note` really is called from several threads at once, which the first
    /// version of this discovered by double-freeing a key under ReleaseSafe.
    mutex: std.Io.Mutex = .init,
    /// `db\x00coll\x00<encoded id>` -> versions, oldest first. Owned keys.
    map: std.StringHashMapUnmanaged(std.ArrayListUnmanaged(Version)) = .empty,
    /// The oldest write sequence the index can speak for. A snapshot below it
    /// is `too_old`.
    horizon: u64 = 0,

    pub fn init(gpa: std.mem.Allocator) Index {
        return .{ .gpa = gpa };
    }

    pub fn deinit(self: *Index) void {
        var it = self.map.iterator();
        while (it.next()) |e| {
            self.gpa.free(e.key_ptr.*);
            e.value_ptr.deinit(self.gpa);
        }
        self.map.deinit(self.gpa);
    }

    fn key(self: *Index, db: []const u8, coll: []const u8, id: []const u8) ![]u8 {
        const buf = try self.gpa.alloc(u8, db.len + coll.len + id.len + 2);
        @memcpy(buf[0..db.len], db);
        buf[db.len] = 0;
        @memcpy(buf[db.len + 1 ..][0..coll.len], coll);
        buf[db.len + 1 + coll.len] = 0;
        @memcpy(buf[db.len + coll.len + 2 ..], id);
        return buf;
    }

    /// Record that a write at `seq` replaced whatever was at `was` -- `null` when
    /// the document did not exist. Never fails a write: an index that cannot
    /// grow forgets history, which costs a reader its snapshot and costs the
    /// writer nothing -- and raises the horizon, so the reader is told so
    /// instead of being shown the present.
    pub fn note(
        self: *Index,
        io: std.Io,
        db: []const u8,
        coll: []const u8,
        id: []const u8,
        seq: u64,
        was: ?u64,
    ) void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        const k = self.key(db, coll, id) catch return self.forget(seq);
        const got = self.map.getOrPut(self.gpa, k) catch {
            self.gpa.free(k);
            return self.forget(seq);
        };
        if (got.found_existing) {
            self.gpa.free(k);
        } else {
            got.value_ptr.* = .empty;
        }
        got.value_ptr.append(self.gpa, .{ .seq = seq, .off = was }) catch {
            if (got.value_ptr.items.len == 0) {
                _ = self.map.remove(k);
                self.gpa.free(k);
            }
            return self.forget(seq);
        };
        if (got.value_ptr.items.len > max_chain) {
            // The oldest superseded version goes, and the horizon rises with it:
            // a snapshot below the version we just forgot can no longer be
            // served, and it must be told so rather than shown the present.
            const dropped = got.value_ptr.orderedRemove(0);
            if (dropped.seq > self.horizon) self.horizon = dropped.seq;
        }
        // Last: it may remove entries, `got`'s among them.
        if (self.map.count() > max_documents) self.evict_oldest();
    }

    /// The window is full: forget the quarter of documents whose last write is
    /// oldest, and raise the horizon only to the newest write forgotten.
    ///
    /// A snapshot above that loses nothing -- every write it could be shielded
    /// from is still here. The window used to forget the document being written
    /// and raise the horizon to *now*, so one bulk insert past 4096 documents
    /// made every open transaction, on any collection, SnapshotTooOld.
    fn evict_oldest(self: *Index) void {
        const Aged = struct { newest: u64, key: []const u8 };
        const aged = self.gpa.alloc(Aged, self.map.count()) catch return;
        defer self.gpa.free(aged);
        var it = self.map.iterator();
        var n: usize = 0;
        while (it.next()) |e| : (n += 1) {
            const versions = e.value_ptr.items;
            aged[n] = .{ .newest = versions[versions.len - 1].seq, .key = e.key_ptr.* };
        }
        std.mem.sort(Aged, aged, {}, struct {
            fn less(_: void, a: Aged, b: Aged) bool {
                return a.newest < b.newest;
            }
        }.less);
        for (aged[0 .. max_documents / 4]) |a| {
            var kv = self.map.fetchRemove(a.key).?;
            kv.value.deinit(self.gpa);
            self.gpa.free(kv.key);
            self.forget(a.newest);
        }
        // A quarter of the table is tombstones now, and every probe after this
        // walks them: measured at 13 us per `note` without this, 0.2 us with it.
        self.map.rehash(std.hash_map.StringContext{});
    }

    /// A version that could not be recorded: no snapshot below its write may be
    /// served, since it would read the present where the past belonged.
    fn forget(self: *Index, seq: u64) void {
        if (seq > self.horizon) self.horizon = seq;
    }

    /// Forget a document's history entirely -- its namespace is gone.
    pub fn forget_namespace(self: *Index, io: std.Io, db: []const u8, coll: []const u8) void {
        self.mutex.lock(io) catch return;
        defer self.mutex.unlock(io);
        var it = self.map.iterator();
        var doomed: std.ArrayListUnmanaged([]const u8) = .empty;
        defer doomed.deinit(self.gpa);
        while (it.next()) |e| {
            const k = e.key_ptr.*;
            const db_end = std.mem.indexOfScalar(u8, k, 0) orelse continue;
            if (!std.mem.eql(u8, k[0..db_end], db)) continue;
            const rest = k[db_end + 1 ..];
            const coll_end = std.mem.indexOfScalar(u8, rest, 0) orelse continue;
            if (!std.mem.eql(u8, rest[0..coll_end], coll)) continue;
            doomed.append(self.gpa, k) catch continue;
        }
        for (doomed.items) |k| {
            if (self.map.fetchRemove(k)) |kv| {
                var list = kv.value;
                list.deinit(self.gpa);
                self.gpa.free(kv.key);
            }
        }
    }

    /// The offsets no snapshot at or above `horizon` may lose: every superseded
    /// version a reader below the newest write could still be sent to.
    ///
    /// This is the *precise* reclamation horizon's input. Without it a
    /// checkpoint has to choose between freeing a window a snapshot still reads
    /// -- which is not a wrong answer but a read of whatever was written there
    /// next, and it would parse -- and freeing nothing at all while any
    /// transaction is open.
    pub fn pinned_offsets(
        self: *Index,
        io: std.Io,
        gpa: std.mem.Allocator,
        horizon: u64,
        out: *std.ArrayListUnmanaged(u64),
    ) !void {
        self.mutex.lock(io) catch return;
        defer self.mutex.unlock(io);
        var it = self.map.valueIterator();
        while (it.next()) |list| {
            for (list.items) |v| {
                // A write at or below the horizon is one every live snapshot is
                // already past, so the version it superseded is unreachable.
                if (v.seq <= horizon) continue;
                if (v.off) |off| try out.append(gpa, off);
            }
        }
    }

    /// Forget history no snapshot can ask for any more. Bounds the index by the
    /// horizon rather than only by its two caps, which is what stops a server
    /// with no open transactions from carrying versions for ever.
    pub fn trim_below(self: *Index, io: std.Io, horizon: u64) void {
        self.mutex.lock(io) catch return;
        defer self.mutex.unlock(io);
        var it = self.map.iterator();
        var emptied: std.ArrayListUnmanaged([]const u8) = .empty;
        defer emptied.deinit(self.gpa);
        while (it.next()) |e| {
            const list = e.value_ptr;
            var w: usize = 0;
            for (list.items) |v| {
                if (v.seq <= horizon) continue;
                list.items[w] = v;
                w += 1;
            }
            list.shrinkRetainingCapacity(w);
            if (w == 0) emptied.append(self.gpa, e.key_ptr.*) catch {};
        }
        for (emptied.items) |k| {
            if (self.map.fetchRemove(k)) |kv| {
                var list = kv.value;
                list.deinit(self.gpa);
                self.gpa.free(kv.key);
            }
        }
        if (horizon > self.horizon) self.horizon = horizon;
    }

    /// Which version of this document a reader at `snapshot` should see.
    pub fn as_of(
        self: *Index,
        io: std.Io,
        db: []const u8,
        coll: []const u8,
        id: []const u8,
        snapshot: u64,
    ) Resolved {
        self.mutex.lock(io) catch return .too_old;
        defer self.mutex.unlock(io);
        if (snapshot < self.horizon) return .too_old;
        var stack_key: [512]u8 = undefined;
        const need = db.len + coll.len + id.len + 2;
        // A key too long for the stack is built on the heap, never skipped:
        // `note` records long keys, and answering `.current` for one showed a
        // snapshot the present. No memory means no answer, which is `too_old`.
        const heap_key: ?[]u8 = if (need > stack_key.len)
            (self.key(db, coll, id) catch return .too_old)
        else
            null;
        defer if (heap_key) |h| self.gpa.free(h);
        const k = heap_key orelse blk: {
            @memcpy(stack_key[0..db.len], db);
            stack_key[db.len] = 0;
            @memcpy(stack_key[db.len + 1 ..][0..coll.len], coll);
            stack_key[db.len + 1 + coll.len] = 0;
            @memcpy(stack_key[db.len + coll.len + 2 ..][0..id.len], id);
            break :blk stack_key[0..need];
        };
        const list = self.map.get(k) orelse return .current;
        // Oldest first, so the first entry above the snapshot is the write the
        // reader must be shielded from -- and what it was *before* that write is
        // what the reader sees.
        for (list.items) |v| {
            if (v.seq <= snapshot) continue;
            return if (v.off) |off| .{ .older = off } else .absent;
        }
        return .current;
    }
};

test "a snapshot reads the version that was current when it was taken" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var idx = Index.init(std.testing.allocator);
    defer idx.deinit();

    // A document created at seq 5 (nothing before it), replaced at 9, replaced
    // again at 12.
    idx.note(io, "d", "c", "id1", 5, null);
    idx.note(io, "d", "c", "id1", 9, 100);
    idx.note(io, "d", "c", "id1", 12, 200);

    // Before it existed.
    try std.testing.expectEqual(Resolved.absent, idx.as_of(io, "d", "c", "id1", 4));
    // After the insert, before the first replace: the offset the insert left.
    try std.testing.expectEqual(Resolved{ .older = 100 }, idx.as_of(io, "d", "c", "id1", 5));
    try std.testing.expectEqual(Resolved{ .older = 100 }, idx.as_of(io, "d", "c", "id1", 8));
    // Between the two replaces.
    try std.testing.expectEqual(Resolved{ .older = 200 }, idx.as_of(io, "d", "c", "id1", 9));
    // At and after the last write, the current version is right.
    try std.testing.expectEqual(Resolved.current, idx.as_of(io, "d", "c", "id1", 12));
    try std.testing.expectEqual(Resolved.current, idx.as_of(io, "d", "c", "id1", 99));

    // A document nobody has written to since the window began.
    try std.testing.expectEqual(Resolved.current, idx.as_of(io, "d", "c", "other", 1));
    // A namespace that is gone takes its history with it.
    idx.forget_namespace(io, "d", "c");
    try std.testing.expectEqual(Resolved.current, idx.as_of(io, "d", "c", "id1", 4));
}

test "a chain longer than the bound raises the horizon rather than growing" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var idx = Index.init(std.testing.allocator);
    defer idx.deinit();
    var seq: u64 = 1;
    while (seq <= max_chain + 5) : (seq += 1) {
        idx.note(io, "d", "c", "id1", seq, seq * 10);
    }
    // The oldest history is gone, and a snapshot that needed it is refused
    // rather than answered from the present -- which is the difference between
    // a bound and a bug.
    try std.testing.expect(idx.horizon > 0);
    try std.testing.expectEqual(Resolved.too_old, idx.as_of(io, "d", "c", "id1", 1));
    // A snapshot inside what is retained still resolves.
    try std.testing.expect(idx.as_of(io, "d", "c", "id1", max_chain + 2) != .too_old);
}

test "a version that cannot be allocated raises the horizon instead of vanishing" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    for (0..3) |fail_at| {
        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = fail_at });
        var idx = Index.init(failing.allocator());
        defer idx.deinit();
        idx.note(io, "d", "c", "id1", 9, 100);
        try std.testing.expect(failing.has_induced_failure);
        // The write at 9 replaced offset 100; a snapshot at 8 must not read the
        // present, and is refused instead.
        try std.testing.expectEqual(Resolved.too_old, idx.as_of(io, "d", "c", "id1", 8));
        try std.testing.expectEqual(Resolved.current, idx.as_of(io, "d", "c", "id1", 9));
    }
}

test "a full window forgets the oldest writes, not the snapshots of everyone" {
    // Past 4096 documents the index used to raise the horizon to the newest
    // write, so a bulk insert made every open transaction SnapshotTooOld.
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var idx = Index.init(std.testing.allocator);
    defer idx.deinit();

    var id_buf: [16]u8 = undefined;
    var seq: u64 = 1;
    while (seq <= max_documents + 1) : (seq += 1) {
        const id = std.fmt.bufPrint(&id_buf, "{d}", .{seq}) catch unreachable;
        idx.note(io, "d", "c", id, seq, null);
    }
    try std.testing.expect(idx.map.count() <= max_documents);
    // A snapshot taken among recent writes still reads: the last insert is
    // invisible to it, and an older document is current.
    const recent = max_documents - 10;
    const last = std.fmt.bufPrint(&id_buf, "{d}", .{max_documents + 1}) catch unreachable;
    try std.testing.expectEqual(Resolved.absent, idx.as_of(io, "d", "c", last, recent));
    try std.testing.expectEqual(Resolved.current, idx.as_of(io, "d", "c", "5", recent));
    // A snapshot older than what was forgotten is told so.
    try std.testing.expectEqual(Resolved.too_old, idx.as_of(io, "d", "c", "5", 2));
}

test "a long key resolves through its history, not to the present" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var idx = Index.init(std.testing.allocator);
    defer idx.deinit();
    const long_id: [600]u8 = @splat('u');
    idx.note(io, "app", "users", &long_id, 5, null);
    idx.note(io, "app", "users", &long_id, 9, 100);
    try std.testing.expectEqual(Resolved.absent, idx.as_of(io, "app", "users", &long_id, 4));
    const before = idx.as_of(io, "app", "users", &long_id, 6);
    try std.testing.expectEqual(Resolved{ .older = 100 }, before);
}
