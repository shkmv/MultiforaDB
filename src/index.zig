//! Secondary indexes: per-collection, single-field and compound, with
//! `unique` and `sparse` options, persisted through the log and used by the
//! query planner as candidate-id generators.
//!
//! The governing invariant: an index is only ever used to produce a
//! candidate id set; the full filter is re-applied to every candidate. An
//! index that over-approximates is merely slow, never wrong. The entire
//! correctness risk collapses onto one question — can the index ever
//! under-approximate? Every design decision here answers that with *no*:
//!
//! - Entry generation mirrors field_matches (src/query.zig) exactly,
//!   indexing the value at the path plus the elements of any array there,
//!   so whole-array equality can never be missed.
//! - A sparse index is never used for a null-valued component ({a: null}
//!   would otherwise miss docs whose field the sparse index skipped).
//! - The _id_ fast path (the docs map) is only used when the queried value's
//!   compare-equivalence class is serialization-canonical: bson.compare
//!   treats int32 1, int64 1 and double 1.0 as equal, but serialize_value
//!   produces different map keys, so a hash lookup would miss.
//! - Entry insertion is infallible after the log append (capacity is
//!   reserved first), so a document can never be live but unindexed.
//!
//! `Entry.key` is an owned, order-preserving byte encoding of the indexed
//! values (see bson.encode_key), so comparing two entries is a memcmp
//! rather than a walk over Values that each live in a different document's
//! arena. `Entry.id` still aliases the docs map key; index removal happens
//! at the top of evict_doc (src/db.zig) — the single chokepoint where a
//! document dies — so that aliasing is safe by construction.

const std = @import("std");
const bson = @import("bson.zig");
const query = @import("query.zig");

/// MongoDB's compound index field limit.
pub const max_index_keys: usize = 32;

/// Cap on the $in cartesian product a plan will generate; beyond it the
/// planner falls back to a scan.
const max_combos: u64 = 100;

/// One key in an index spec. `path` is owned by the Index.
pub const IndexKey = struct {
    path: []const u8,
    descending: bool,
};

/// One index entry. `key` is the gpa-owned encoded form of this document's
/// values for the index's paths, concatenated column by column; `id`
/// aliases the docs map key.
pub const Entry = struct {
    key: []const u8,
    id: []const u8,
};

/// Entries built for one document, before they are committed to the index.
pub const BuiltEntries = struct {
    entries: std.ArrayListUnmanaged(Entry),
    multikey: bool,

    pub fn deinit(self: *BuiltEntries, gpa: std.mem.Allocator) void {
        for (self.entries.items) |e| gpa.free(e.key);
        self.entries.deinit(gpa);
    }
};

pub const Index = struct {
    name: []const u8,
    keys: []const IndexKey,
    unique: bool,
    sparse: bool,
    /// expireAfterSeconds when this is a TTL index, else null. Documents
    /// whose indexed value is a datetime older than this many seconds are
    /// deleted by Engine.ttl_sweep (src/db.zig); the index itself only
    /// carries the setting. Always within
    /// [0, max_expire_after_seconds] — parse_spec is the only producer.
    ttl: ?i64,
    multikey: bool,
    entries: std.ArrayListUnmanaged(Entry),

    pub fn init(gpa: std.mem.Allocator, name: []const u8, keys: []const IndexKey, unique: bool, sparse: bool, ttl: ?i64) !Index {
        var self: Index = .{
            .name = undefined,
            .keys = undefined,
            .unique = unique,
            .sparse = sparse,
            .ttl = ttl,
            .multikey = false,
            .entries = .empty,
        };
        self.name = try gpa.dupe(u8, name);
        const owned_keys = try gpa.alloc(IndexKey, keys.len);
        var n: usize = 0;
        errdefer {
            for (owned_keys[0..n]) |k| gpa.free(k.path);
            gpa.free(owned_keys);
            gpa.free(self.name);
        }
        while (n < keys.len) : (n += 1) {
            owned_keys[n] = .{ .path = try gpa.dupe(u8, keys[n].path), .descending = keys[n].descending };
        }
        self.keys = owned_keys;
        return self;
    }

    pub fn deinit(self: *Index, gpa: std.mem.Allocator) void {
        for (self.entries.items) |e| gpa.free(e.key);
        self.entries.deinit(gpa);
        for (self.keys) |k| gpa.free(k.path);
        gpa.free(self.keys);
        gpa.free(self.name);
    }

    // -- entry generation ---------------------------------------------------

    /// Build the entries one document contributes. Mirrors field_matches
    /// (src/query.zig): the value at each path plus the elements of any
    /// array there, so both `{tags: "a"}` element queries and whole-array
    /// equality on `{tags: ["a","b"]}` are covered. Returns an empty list
    /// for a sparse index when a path yields no values (the document is
    /// skipped); a non-sparse index indexes missing fields as null.
    pub fn build_entries(self: *const Index, gpa: std.mem.Allocator, doc: *const bson.Document, id: []const u8) !BuiltEntries {
        var per_path: std.ArrayListUnmanaged(std.ArrayListUnmanaged(bson.Value)) = .empty;
        defer {
            for (per_path.items) |*list| list.deinit(gpa);
            per_path.deinit(gpa);
        }
        var multikey = false;
        var multi_paths: usize = 0;

        for (self.keys) |k| {
            var values: std.ArrayListUnmanaged(bson.Value) = .empty;
            errdefer values.deinit(gpa);
            try query.collect_values(gpa, doc.pairs, k.path, &values, 0);
            // Index the array itself and each element, like field_matches.
            const direct = values.items.len;
            var i: usize = 0;
            while (i < direct) : (i += 1) {
                if (values.items[i] == .array) {
                    multikey = true;
                    for (values.items[i].array) |elem| try values.append(gpa, elem);
                }
            }
            if (direct > 1) multikey = true;
            if (values.items.len > 1) multi_paths += 1;
            if (values.items.len == 0) {
                if (self.sparse) return .{ .entries = .empty, .multikey = false };
                try values.append(gpa, .null);
            }
            try per_path.append(gpa, values);
        }
        if (multi_paths > 1) return error.ParallelArrays;

        // Cartesian product across paths, then dedupe identical entries.
        var out: std.ArrayListUnmanaged(Entry) = .empty;
        errdefer {
            for (out.items) |e| gpa.free(e.key);
            out.deinit(gpa);
        }
        const nkeys = self.keys.len;
        var limits: [max_index_keys]usize = undefined;
        for (0..nkeys) |ci| limits[ci] = per_path.items[ci].items.len;
        var choice: [max_index_keys]usize = undefined;
        @memset(choice[0..nkeys], 0);
        // One reused buffer; each finished key is copied out to its own
        // exact-sized allocation.
        var enc: std.ArrayListUnmanaged(u8) = .empty;
        defer enc.deinit(gpa);
        while (true) {
            enc.clearRetainingCapacity();
            for (0..nkeys) |ci| try bson.encode_key(per_path.items[ci].items[choice[ci]], gpa, &enc);
            const key = try gpa.dupe(u8, enc.items);
            errdefer gpa.free(key);
            try out.append(gpa, .{ .key = key, .id = id });
            if (!advance_choice(choice[0..nkeys], limits[0..nkeys])) break;
        }
        if (out.items.len > 1) {
            std.mem.sort(Entry, out.items, {}, entry_less);
            var w: usize = 1;
            for (out.items[1..]) |e| {
                if (compare_entries(out.items[w - 1], e) != .eq) {
                    out.items[w] = e;
                    w += 1;
                } else {
                    gpa.free(e.key);
                }
            }
            out.items.len = w;
        }
        return .{ .entries = out, .multikey = multikey };
    }

    // -- mutation -----------------------------------------------------------

    /// Ensure the entry array has room for `n` more entries. Called before
    /// the log append, so the subsequent insert_entries is infallible.
    pub fn reserve_for(self: *Index, gpa: std.mem.Allocator, n: usize) !void {
        try self.entries.ensureUnusedCapacity(gpa, n);
    }

    /// Insert pre-built entries (maintaining sort order) and drain the
    /// batch: ownership of each entry's key slice moves into the index, so
    /// the batch's deinit must not free them. Infallible: capacity must
    /// already be reserved.
    pub fn insert_entries(self: *Index, built: *BuiltEntries) void {
        for (built.entries.items) |e| {
            const pos = self.insert_pos(e);
            self.entries.insertAssumeCapacity(pos, e);
        }
        // Key slices now belong to the index; forget them in the batch so
        // its deinit only frees the (now empty) ArrayList buffer.
        built.entries.items.len = 0;
    }

    /// Build, check, and insert entries for one document — the whole
    /// entry-commit protocol in one call, used everywhere a single document
    /// joins an index (create, rebuild on open). Writes that must reserve
    /// capacity before a log append use the split build/reserve/insert form
    /// directly.
    ///
    /// With `enforce_unique` false a duplicate is tolerated rather than
    /// rejected (the rebuild path keeps the index and warns); the return
    /// value reports whether that happened.
    pub fn add_doc(self: *Index, gpa: std.mem.Allocator, doc: *const bson.Document, id: []const u8, enforce_unique: bool) !bool {
        var built = try self.build_entries(gpa, doc, id);
        // Runs on success too: insert_entries drains the keys, leaving only
        // the (now empty) ArrayList buffer to free.
        defer built.deinit(gpa);
        var duplicate = false;
        if (self.unique) {
            self.check_unique(built.entries.items, id) catch |err| {
                if (enforce_unique) return err;
                duplicate = true;
            };
        }
        if (built.multikey) self.multikey = true;
        try self.reserve_for(gpa, built.entries.items.len);
        self.insert_entries(&built);
        return duplicate;
    }

    /// Append one document's entries without maintaining sort order. Pairs
    /// with `finish_bulk`, which sorts the whole array once at the end.
    ///
    /// This is the bulk counterpart of `add_doc`. Inserting documents one at
    /// a time keeps the array sorted by memmoving the tail on every entry,
    /// so building an index over n documents moves O(n²) bytes — that is the
    /// whole cost of createIndex on a large collection. Appending and
    /// sorting once is O(n log n) comparisons and no memmove.
    pub fn append_doc_entries(self: *Index, gpa: std.mem.Allocator, doc: *const bson.Document, id: []const u8) !void {
        var built = try self.build_entries(gpa, doc, id);
        // Runs on success too: the append below drains the keys, leaving
        // only the (now empty) ArrayList buffer to free.
        defer built.deinit(gpa);
        try self.entries.appendSlice(gpa, built.entries.items);
        if (built.multikey) self.multikey = true;
        // Key slices now belong to the index.
        built.entries.items.len = 0;
    }

    /// Sort the entries collected by `append_doc_entries` into the index's
    /// total order and, for a unique index, look for duplicate keys — one
    /// adjacent-pair scan instead of a binary search per document.
    ///
    /// With `enforce_unique` false a duplicate is tolerated rather than
    /// rejected, matching `add_doc`; the return value reports whether that
    /// happened.
    pub fn finish_bulk(self: *Index, enforce_unique: bool) error{DuplicateKeyIndex}!bool {
        std.mem.sort(Entry, self.entries.items, {}, entry_less);
        if (!self.unique or self.entries.items.len < 2) return false;

        var duplicate = false;
        for (self.entries.items[1..], 0..) |cur, prev_i| {
            const prev = self.entries.items[prev_i];
            // Sorting puts equal keys next to each other.
            if (!std.mem.eql(u8, prev.key, cur.key)) continue;
            // A document's own entries were deduped at build time, so equal
            // keys under one id are not a conflict — same rule as
            // check_unique's exclude_id.
            if (std.mem.eql(u8, prev.id, cur.id)) continue;
            if (enforce_unique) return error.DuplicateKeyIndex;
            duplicate = true;
        }
        return duplicate;
    }

    /// Remove every entry for `id` and free its key slices. Infallible.
    /// One compaction pass: removing in place would memmove the tail per hit.
    pub fn remove_id(self: *Index, gpa: std.mem.Allocator, id: []const u8) void {
        var w: usize = 0;
        for (self.entries.items) |e| {
            if (std.mem.eql(u8, e.id, id)) {
                gpa.free(e.key);
            } else {
                self.entries.items[w] = e;
                w += 1;
            }
        }
        self.entries.items.len = w;
    }

    /// Remove the entries `doc` contributed, locating each by binary search
    /// instead of scanning the array.
    ///
    /// Entry generation is a pure function of the document, so the entries
    /// to remove can be regenerated and looked up directly. `remove_id`
    /// walks every entry in the index comparing ids, which made a single
    /// document update cost O(index size) per index — the dominant cost of
    /// updateMany and deleteMany on a large collection.
    ///
    /// Infallible by construction: regeneration allocates and can fail, and
    /// a document the index cannot key contributed nothing to remove, so
    /// either way it falls back to the scan, which is always correct.
    pub fn remove_doc(self: *Index, gpa: std.mem.Allocator, doc: *const bson.Document, id: []const u8) void {
        var built = self.build_entries(gpa, doc, id) catch return self.remove_id(gpa, id);
        defer built.deinit(gpa);
        // Sparse index that skipped this document: nothing was inserted.
        if (built.entries.items.len == 0) return;

        // Positions must be removed high-to-low so the earlier ones stay
        // valid. build_entries returns its entries sorted, and the array is
        // in the same order, so positions come out ascending already.
        var found: [max_index_keys]usize = undefined;
        var n: usize = 0;
        for (built.entries.items) |want| {
            const pos = std.sort.lowerBound(Entry, self.entries.items, want, compare_entries);
            if (pos >= self.entries.items.len) continue;
            const have = self.entries.items[pos];
            // compare_entries orders by key then id, so an exact hit means
            // this is the very entry the document contributed.
            if (compare_entries(have, want) != .eq) continue;
            if (n == found.len) return self.remove_id(gpa, id); // more entries than we can track
            found[n] = pos;
            n += 1;
        }
        // A document that generated entries we cannot find would leave the
        // index stale, which is worse than being slow.
        if (n != built.entries.items.len) return self.remove_id(gpa, id);

        var i = n;
        while (i > 0) {
            i -= 1;
            gpa.free(self.entries.items[found[i]].key);
            _ = self.entries.orderedRemove(found[i]);
        }
    }

    /// Reject when any of `new_entries` has a key already present under a
    /// different id. Entries with `exclude_id` (the replacing document's
    /// own old entries) are allowed.
    pub fn check_unique(self: *const Index, new_entries: []const Entry, exclude_id: []const u8) error{DuplicateKeyIndex}!void {
        for (new_entries) |e| {
            const start = self.lower_bound_prefix(e.key);
            const end = self.upper_bound_prefix(e.key);
            for (self.entries.items[start..end]) |existing| {
                if (!std.mem.eql(u8, existing.id, exclude_id)) return error.DuplicateKeyIndex;
            }
        }
    }

    fn insert_pos(self: *const Index, e: Entry) usize {
        return std.sort.lowerBound(Entry, self.entries.items, e, compare_entries);
    }

    // -- search -------------------------------------------------------------

    /// All ids whose key equals `key` (component-wise). For a partial key
    /// (fewer components than the index has) this is a prefix search.
    pub fn lookup_eq(self: *const Index, gpa: std.mem.Allocator, key: []const bson.Value, out: *std.ArrayListUnmanaged([]const u8)) !void {
        var enc: std.ArrayListUnmanaged(u8) = .empty;
        defer enc.deinit(gpa);
        for (key) |v| try bson.encode_key(v, gpa, &enc);
        const start = self.lower_bound_prefix(enc.items);
        const end = self.upper_bound_prefix(enc.items);
        var i = start;
        while (i < end) : (i += 1) try out.append(gpa, self.entries.items[i].id);
    }

    /// All ids whose key starts with `prefix` and whose component at
    /// `prefix.len` falls within [lo, hi]. Range bounds apply to the next
    /// component after the equality prefix.
    pub fn lookup_range(
        self: *const Index,
        gpa: std.mem.Allocator,
        prefix: []const bson.Value,
        lo: ?bson.Value,
        lo_incl: bool,
        hi: ?bson.Value,
        hi_incl: bool,
        out: *std.ArrayListUnmanaged([]const u8),
    ) !void {
        // The array is sorted on this component too, so both bounds are
        // binary searches. Scanning the whole equality band and filtering
        // made a range on the first component touch every entry in the
        // index — O(n) for what is O(log n + result).
        var enc: std.ArrayListUnmanaged(u8) = .empty;
        defer enc.deinit(gpa);
        for (prefix) |v| try bson.encode_key(v, gpa, &enc);
        const prefix_len = enc.items.len;

        // Clamp into the equality band: lo/hi constrain only the component
        // at prefix.len, so the bounds alone would reach past the entries
        // that share the prefix.
        var start = self.lower_bound_prefix(enc.items[0..prefix_len]);
        var end = self.upper_bound_prefix(enc.items[0..prefix_len]);

        if (lo) |l| {
            enc.items.len = prefix_len;
            try bson.encode_key(l, gpa, &enc);
            // Inclusive wants the first entry not less than lo; exclusive
            // wants the first one strictly greater.
            const bound = if (lo_incl) self.lower_bound_prefix(enc.items) else self.upper_bound_prefix(enc.items);
            start = @max(start, bound);
        }
        if (hi) |h| {
            enc.items.len = prefix_len;
            try bson.encode_key(h, gpa, &enc);
            const bound = if (hi_incl) self.upper_bound_prefix(enc.items) else self.lower_bound_prefix(enc.items);
            end = @min(end, bound);
        }
        if (start >= end) return;

        for (self.entries.items[start..end]) |e| try out.append(gpa, e.id);
    }

    /// First entry whose first `prefix.len` components are not less than
    /// `prefix`.
    fn lower_bound_prefix(self: *const Index, prefix: []const u8) usize {
        return std.sort.lowerBound(Entry, self.entries.items, prefix, prefix_order);
    }

    /// First entry whose first `prefix.len` components are greater than
    /// `prefix`.
    fn upper_bound_prefix(self: *const Index, prefix: []const u8) usize {
        return std.sort.upperBound(Entry, self.entries.items, prefix, prefix_order);
    }

    // -- serialization ------------------------------------------------------

    /// The canonical spec document bytes
    /// ({v, key, name, unique?, sparse?, expireAfterSeconds?}) stored in the
    /// log and used to rebuild the index on replay.
    pub fn write_spec(self: *const Index, gpa: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8)) !void {
        var arena = std.heap.ArenaAllocator.init(gpa);
        defer arena.deinit();
        var pairs: std.ArrayListUnmanaged(bson.Pair) = .empty;
        try self.spec_pairs(arena.allocator(), &pairs);
        try bson.write_doc(pairs.items, gpa, out);
    }

    /// The spec as pairs in `arena` (values alias this index's own storage,
    /// which outlives any reply). Used by listIndexes.
    pub fn spec_pairs(self: *const Index, arena: std.mem.Allocator, out: *std.ArrayListUnmanaged(bson.Pair)) !void {
        try out.append(arena, .{ .key = "v", .value = .{ .int32 = 2 } });
        const key_pairs = try arena.alloc(bson.Pair, self.keys.len);
        for (self.keys, 0..) |k, i| {
            key_pairs[i] = .{ .key = k.path, .value = if (k.descending) .{ .int32 = -1 } else .{ .int32 = 1 } };
        }
        try out.append(arena, .{ .key = "key", .value = .{ .doc = key_pairs } });
        try out.append(arena, .{ .key = "name", .value = .{ .string = self.name } });
        if (self.unique) try out.append(arena, .{ .key = "unique", .value = .{ .bool = true } });
        if (self.sparse) try out.append(arena, .{ .key = "sparse", .value = .{ .bool = true } });
        // int32 like MongoDB: parse_spec caps the value at
        // max_expire_after_seconds, so the cast always fits.
        if (self.ttl) |secs| try out.append(arena, .{ .key = "expireAfterSeconds", .value = .{ .int32 = @intCast(secs) } });
    }

    pub fn spec_equal(a: *const Index, b: *const Index) bool {
        if (!std.mem.eql(u8, a.name, b.name)) return false;
        if (a.unique != b.unique or a.sparse != b.sparse) return false;
        if (!std.meta.eql(a.ttl, b.ttl)) return false;
        if (a.keys.len != b.keys.len) return false;
        for (a.keys, b.keys) |ka, kb| {
            if (!std.mem.eql(u8, ka.path, kb.path)) return false;
            if (ka.descending != kb.descending) return false;
        }
        return true;
    }
};

/// The index whose key pattern is exactly `key_pairs` (same paths, same
/// order, same directions), or null. Keeps the IndexKey layout — and what
/// counts as a match — inside this module.
pub fn find_by_key_pattern(indexes: []const Index, key_pairs: []const bson.Pair) ?*const Index {
    for (indexes) |*ix| {
        if (ix.keys.len != key_pairs.len) continue;
        var match = true;
        for (ix.keys, key_pairs) |k, kp| {
            if (!std.mem.eql(u8, k.path, kp.key) or k.descending != descending(kp.value)) {
                match = false;
                break;
            }
        }
        if (match) return ix;
    }
    return null;
}

pub const SpecError = error{ InvalidIndexSpec, TtlOnCompoundIndex, InvalidExpireAfterSeconds, OutOfMemory };

/// Parse {key: {...}, name?, unique?, sparse?, expireAfterSeconds?} from a
/// spec document — the form drivers send and the form the log stores.
pub fn parse_spec(gpa: std.mem.Allocator, spec: *const bson.Document) SpecError!Index {
    const key_value = bson.get_pair(spec.pairs, "key") orelse return error.InvalidIndexSpec;
    const key_pairs = switch (key_value) {
        .doc => |p| p,
        else => return error.InvalidIndexSpec,
    };
    if (key_pairs.len == 0 or key_pairs.len > max_index_keys) return error.InvalidIndexSpec;
    var keys: [max_index_keys]IndexKey = undefined;
    for (key_pairs, 0..) |p, i| {
        const ok_mag = switch (p.value) {
            .int32 => |n| n == 1 or n == -1,
            .int64 => |n| n == 1 or n == -1,
            .double => |n| n == 1.0 or n == -1.0,
            else => false,
        };
        if (!ok_mag) return error.InvalidIndexSpec;
        keys[i] = .{ .path = p.key, .descending = descending(p.value) };
    }
    var unique = false;
    var sparse = false;
    if (bson.get_pair(spec.pairs, "unique")) |v| unique = query.truthy(v);
    if (bson.get_pair(spec.pairs, "sparse")) |v| sparse = query.truthy(v);
    var ttl: ?i64 = null;
    if (bson.get_pair(spec.pairs, "expireAfterSeconds")) |v| {
        ttl = try expire_after_seconds(v);
        // MongoDB's rule: TTL is a single-field index option. A compound key
        // would leave it ambiguous which component dates the document.
        if (key_pairs.len != 1) return error.TtlOnCompoundIndex;
    }
    const name_value = bson.get_pair(spec.pairs, "name") orelse {
        const nm = try default_name(gpa, key_pairs);
        defer gpa.free(nm);
        return Index.init(gpa, nm, keys[0..key_pairs.len], unique, sparse, ttl);
    };
    const name = switch (name_value) {
        .string => |s| s,
        else => return error.InvalidIndexSpec,
    };
    return Index.init(gpa, name, keys[0..key_pairs.len], unique, sparse, ttl);
}

/// MongoDB's bound on expireAfterSeconds. Keeping it means a TTL always
/// round-trips as an int32, exactly as a real server reports it.
pub const max_expire_after_seconds: i64 = 2147483647;

/// The seconds in an `expireAfterSeconds` option: integral and within
/// [0, max_expire_after_seconds]. 0 is legal (expire at the stored instant);
/// a negative, fractional, out-of-range or non-numeric value is not. A
/// double is accepted because that is what a JavaScript driver sends for a
/// plain number — and the range check runs before the conversion, so
/// @intFromFloat is always defined.
fn expire_after_seconds(v: bson.Value) error{InvalidExpireAfterSeconds}!i64 {
    const secs: i64 = switch (v) {
        .int32 => |n| n,
        .int64 => |n| n,
        .double => |d| blk: {
            if (!std.math.isFinite(d) or @trunc(d) != d) return error.InvalidExpireAfterSeconds;
            if (d < 0 or d > @as(f64, @floatFromInt(max_expire_after_seconds))) return error.InvalidExpireAfterSeconds;
            break :blk @intFromFloat(d);
        },
        else => return error.InvalidExpireAfterSeconds,
    };
    if (secs < 0 or secs > max_expire_after_seconds) return error.InvalidExpireAfterSeconds;
    return secs;
}

/// Whether a key-pattern direction value means descending. The single
/// definition of what -1 means in a key pattern, shared with dropIndexes'
/// key-pattern matching.
pub fn descending(v: bson.Value) bool {
    return switch (v) {
        .int32 => |n| n < 0,
        .int64 => |n| n < 0,
        .double => |n| n < 0,
        else => false,
    };
}

/// MongoDB's default index name: a_1_b_-1.
fn default_name(gpa: std.mem.Allocator, key_pairs: []const bson.Pair) ![]u8 {
    var out: std.ArrayListUnmanaged(u8) = .empty;
    errdefer out.deinit(gpa);
    for (key_pairs, 0..) |p, i| {
        if (i > 0) try out.append(gpa, '_');
        try out.appendSlice(gpa, p.key);
        try out.append(gpa, '_');
        if (descending(p.value)) {
            try out.append(gpa, '-');
        }
        try out.append(gpa, '1');
    }
    return out.toOwnedSlice(gpa);
}

// ---------------------------------------------------------------------------
// Comparison
// ---------------------------------------------------------------------------

/// Encoded-key byte order, tie-broken by the id bytes. This is the total
/// order the entry array is kept in.
///
/// bson.encode_key guarantees this reproduces component-wise bson.compare
/// exactly, so ordering is a memcmp. Key direction is deliberately not
/// applied here: uniqueness and candidate generation are direction
/// independent, and sorting handles direction itself.
pub fn compare_entries(a: Entry, b: Entry) std.math.Order {
    const o = std.mem.order(u8, a.key, b.key);
    if (o != .eq) return o;
    return std.mem.order(u8, a.id, b.id);
}

fn entry_less(_: void, a: Entry, b: Entry) bool {
    return compare_entries(a, b) == .lt;
}

/// Order of an encoded `prefix` against an entry key — `.eq` when the key
/// starts with it. The search-side counterpart of compare_entries: no id
/// tie-break, so a partial key matches a whole range.
///
/// Comparing raw bytes is sound because every column encoding is
/// self-delimiting, so a prefix of the encoded key is exactly the encoding
/// of its leading columns.
fn prefix_order(prefix: []const u8, e: Entry) std.math.Order {
    const n = @min(prefix.len, e.key.len);
    const o = std.mem.order(u8, prefix[0..n], e.key[0..n]);
    if (o != .eq) return o;
    // The key ran out first, so it sorts below the prefix.
    if (prefix.len > e.key.len) return .gt;
    return .eq;
}

/// Advance an odometer of positions, each bounded by the matching `limits`
/// entry. Returns false once it wraps, i.e. the product is exhausted.
fn advance_choice(choice: []usize, limits: []const usize) bool {
    var i = choice.len;
    while (i > 0) {
        i -= 1;
        choice[i] += 1;
        if (choice[i] < limits[i]) return true;
        choice[i] = 0;
    }
    return false;
}

fn less_ids(_: void, a: []const u8, b: []const u8) bool {
    return std.mem.order(u8, a, b) == .lt;
}

// ---------------------------------------------------------------------------
// Query planning
// ---------------------------------------------------------------------------

const Clause = struct {
    path: []const u8,
    value: bson.Value,
};

/// Flatten top-level pairs and $and members into AND-ed predicates. Every
/// other top-level operator ($or, $nor, ...) is skipped: the full filter is
/// re-applied later, so a usable sibling still yields a valid superset.
fn flatten_clauses(gpa: std.mem.Allocator, pairs: []const bson.Pair, out: *std.ArrayListUnmanaged(Clause)) !void {
    for (pairs) |p| {
        if (p.key.len > 0 and p.key[0] == '$') {
            if (std.mem.eql(u8, p.key, "$and")) {
                const members = switch (p.value) {
                    .array => |a| a,
                    else => continue,
                };
                for (members) |m| {
                    const mp = switch (m) {
                        .doc => |d| d,
                        else => continue,
                    };
                    try flatten_clauses(gpa, mp, out);
                }
            }
            continue;
        }
        try out.append(gpa, .{ .path = p.key, .value = p.value });
    }
}

/// Per-index-component info extracted from the filter clauses.
const CompInfo = struct {
    eq: ?bson.Value = null,
    in_values: ?[]const bson.Value = null,
    lo: ?bson.Value = null,
    lo_incl: bool = false,
    hi: ?bson.Value = null,
    hi_incl: bool = false,
};

/// Extract the usable constraint from one clause value: a bare non-regex
/// equality, or an operator doc whose operators are all in
/// {$eq, $in, $gt, $gte, $lt, $lte}. Anything else leaves the info
/// untouched (unusable — the full filter is re-applied anyway).
fn analyze_clause(value: bson.Value, info: *CompInfo) void {
    if (value == .doc) {
        const pairs = value.doc;
        if (pairs.len > 0 and !query.all_operator_keys(pairs)) {
            // Bare document equality: {a: {n: 1}} compares the whole doc.
            info.eq = value;
            return;
        }
        for (pairs) |p| {
            if (std.mem.eql(u8, p.key, "$eq")) {
                info.eq = p.value;
            } else if (std.mem.eql(u8, p.key, "$in")) {
                info.in_values = switch (p.value) {
                    .array => |a| a,
                    else => return,
                };
            } else if (std.mem.eql(u8, p.key, "$gt")) {
                info.lo = p.value;
                info.lo_incl = false;
            } else if (std.mem.eql(u8, p.key, "$gte")) {
                info.lo = p.value;
                info.lo_incl = true;
            } else if (std.mem.eql(u8, p.key, "$lt")) {
                info.hi = p.value;
                info.hi_incl = false;
            } else if (std.mem.eql(u8, p.key, "$lte")) {
                info.hi = p.value;
                info.hi_incl = true;
            } else {
                info.eq = null;
                info.in_values = null;
                info.lo = null;
                info.hi = null;
                return;
            }
        }
        return;
    }
    if (value == .regex) return;
    info.eq = value;
}

/// A candidate-generation plan for one index: `lookup_keys` is the
/// cartesian product of the leading equality/$in components (each key has
/// `key_len` Values aliasing the filter), plus an optional range on the
/// next component.
pub const Plan = struct {
    index: *const Index,
    lookup_keys: std.ArrayListUnmanaged([]const bson.Value),
    lo: ?bson.Value,
    lo_incl: bool,
    hi: ?bson.Value,
    hi_incl: bool,
    /// The candidates come out already in the requested sort order, so the
    /// caller can skip sorting and stop as soon as the page is full.
    provides_sort: bool = false,
    /// That order is the reverse of the index's.
    backward: bool = false,

    pub fn deinit(self: *Plan, gpa: std.mem.Allocator) void {
        for (self.lookup_keys.items) |k| gpa.free(k);
        self.lookup_keys.deinit(gpa);
    }

    /// How many leading index components the lookup keys pin down. Every key
    /// is built with the same component count, and there is always at least
    /// one (a pure range plan appends a single empty key).
    pub fn key_len(self: *const Plan) usize {
        return self.lookup_keys.items[0].len;
    }

    /// Collect the candidate ids, sorted and deduplicated. Range scans can
    /// return the same id non-adjacently (a doc with {tags: ["a","b"]}
    /// contributes two entries inside one range), so adjacent-dup skipping
    /// would be wrong.
    ///
    /// Duplicates are only possible from a multikey index (one document,
    /// several entries) or from several lookup keys (whose ranges can be the
    /// same key repeated, as in {$in: [1, 1]}); the common single-key lookup
    /// on a non-multikey index skips the pass entirely.
    pub fn search(self: *const Plan, gpa: std.mem.Allocator, out: *std.ArrayListUnmanaged([]const u8)) !void {
        for (self.lookup_keys.items) |key| {
            if (self.lo == null and self.hi == null) {
                try self.index.lookup_eq(gpa, key, out);
            } else {
                try self.index.lookup_range(gpa, key, self.lo, self.lo_incl, self.hi, self.hi_incl, out);
            }
        }
        // Entries come out of the array in key order, so a forward scan is
        // already sorted; a backward one just reads it the other way. This
        // must happen before the dedupe pass below, which sorts by id and
        // would destroy the order — the conditions that set provides_sort
        // are exactly the ones under which that pass is skipped.
        if (self.provides_sort and self.backward) std.mem.reverse([]const u8, out.items);

        const may_repeat = self.index.multikey or self.lookup_keys.items.len > 1;
        if (may_repeat and out.items.len > 1) {
            std.mem.sort([]const u8, out.items, {}, less_ids);
            var w: usize = 1;
            for (out.items[1..]) |id| {
                if (!std.mem.eql(u8, id, out.items[w - 1])) {
                    out.items[w] = id;
                    w += 1;
                }
            }
            out.items.len = w;
        }
    }
};

/// Pick the index (if any) that can generate a superset of the matching
/// documents: the one covering the longest leading run of equality/$in
/// predicates, optionally with a range on the next key. Returns null when
/// nothing usable remains — the caller scans.
pub fn plan(gpa: std.mem.Allocator, indexes: []const Index, filter: []const bson.Pair, sort: []const query.SortKey) !?Plan {
    if (indexes.len == 0) return null;
    var clauses: std.ArrayListUnmanaged(Clause) = .empty;
    defer clauses.deinit(gpa);
    try flatten_clauses(gpa, filter, &clauses);

    var best: ?Plan = null;
    for (indexes) |*ix| {
        var cand = (try evaluate_index(gpa, ix, clauses.items, sort)) orelse continue;
        if (best) |b| {
            if (plan_better(&cand, &b)) {
                best.?.deinit(gpa);
                best = cand;
            } else {
                cand.deinit(gpa);
            }
        } else {
            best = cand;
        }
    }
    return best;
}

fn plan_better(a: *const Plan, b: *const Plan) bool {
    if (a.key_len() != b.key_len()) return a.key_len() > b.key_len();
    // Same selectivity: providing the sort saves ordering the whole result.
    if (a.provides_sort != b.provides_sort) return a.provides_sort;
    const a_range = a.lo != null or a.hi != null;
    const b_range = b.lo != null or b.hi != null;
    if (a_range != b_range) return a_range;
    return a.lookup_keys.items.len < b.lookup_keys.items.len;
}

/// Whether scanning `ix` in order satisfies `sort`, and if so whether that
/// means reading the array backwards.
///
/// The sort keys must line up with the index components that follow the
/// equality-pinned prefix: those components are fixed to one value each, so
/// they do not affect the order of what remains. Directions must agree
/// uniformly — every key the same way round, or every key opposite — since
/// the array can only be read forwards or backwards.
///
/// A multikey index is excluded: it emits a document once per indexed
/// value, so its order is not an order on documents.
fn index_provides_sort(ix: *const Index, run: usize, sort: []const query.SortKey) ?bool {
    if (sort.len == 0 or ix.multikey) return null;
    if (run + sort.len > ix.keys.len) return null;

    const backward = sort[0].descending != ix.keys[run].descending;
    for (sort, 0..) |sk, i| {
        const k = ix.keys[run + i];
        if (!std.mem.eql(u8, sk.path, k.path)) return null;
        if ((sk.descending != k.descending) != backward) return null;
    }
    return backward;
}

fn evaluate_index(gpa: std.mem.Allocator, ix: *const Index, clauses: []const Clause, sort: []const query.SortKey) !?Plan {
    const n = ix.keys.len;
    var infos: [max_index_keys]CompInfo = undefined;
    for (0..n) |i| {
        var info = CompInfo{};
        for (clauses) |cl| {
            if (std.mem.eql(u8, cl.path, ix.keys[i].path)) analyze_clause(cl.value, &info);
        }
        infos[i] = info;
    }

    // Longest leading run of equality/$in components.
    var run: usize = 0;
    while (run < n and (infos[run].eq != null or infos[run].in_values != null)) run += 1;
    var lo: ?bson.Value = null;
    var lo_incl = false;
    var hi: ?bson.Value = null;
    var hi_incl = false;
    if (run < n) {
        lo = infos[run].lo;
        lo_incl = infos[run].lo_incl;
        hi = infos[run].hi;
        hi_incl = infos[run].hi_incl;
    }
    const sort_dir = index_provides_sort(ix, run, sort);
    // With no filter to narrow anything down, a full index scan is only
    // worth it when it is what produces the ordering — otherwise scanning
    // the docs map directly is strictly cheaper.
    if (run == 0 and lo == null and hi == null and sort_dir == null) return null;

    // A two-sided range on a multikey index can under-approximate: a doc
    // like {a: [1, 2]} satisfies {a: {$gt: 5, $lt: 25}} with the array for
    // the lower bound (rank 5 > 5) and an element for the upper (1 < 25),
    // so no single entry lies inside (5, 25) — the range scan would miss
    // it. One-sided ranges are safe: whichever candidate satisfies the
    // bound is itself an entry inside it. Equality/$in are unaffected.
    if (ix.multikey and lo != null and hi != null) return null;

    // A sparse index skips documents missing a field; {a: null} would
    // otherwise miss them. Never use a sparse index for a null component.
    if (ix.sparse) {
        for (0..run) |i| {
            if (infos[i].eq) |v| {
                if (v == .null) return null;
            }
            if (infos[i].in_values) |list| {
                for (list) |m| if (m == .null) return null;
            }
        }
        if (lo) |v| if (v == .null) return null;
        if (hi) |v| if (v == .null) return null;
    }

    var counts: [max_index_keys]usize = undefined;
    for (0..run) |i| {
        counts[i] = if (infos[i].eq != null) 1 else infos[i].in_values.?.len;
    }
    var combos: u64 = 1;
    for (0..run) |i| {
        // A single huge $in list (or a product over 100) falls back to a
        // scan; checking the factor first keeps the product from wrapping.
        if (counts[i] > max_combos) return null;
        combos *= counts[i];
        if (combos > max_combos) return null;
    }

    var pl = Plan{
        .index = ix,
        .lookup_keys = .empty,
        .lo = lo,
        .lo_incl = lo_incl,
        .hi = hi,
        .hi_incl = hi_incl,
    };
    // Several lookup keys ($in) concatenate disjoint ranges, whose
    // concatenation is not ordered.
    pl.provides_sort = sort_dir != null and combos == 1;
    pl.backward = sort_dir orelse false;
    errdefer pl.deinit(gpa);
    if (run == 0) {
        const empty = try gpa.alloc(bson.Value, 0);
        errdefer gpa.free(empty);
        try pl.lookup_keys.append(gpa, empty);
    } else {
        var choice: [max_index_keys]usize = undefined;
        @memset(choice[0..run], 0);
        while (true) {
            const key = try gpa.alloc(bson.Value, run);
            errdefer gpa.free(key);
            // An eq component contributes its single value; an $in
            // component the choice-th member. (Never materialize the
            // single-value option as a temporary array: it would dangle.)
            for (0..run) |i| {
                key[i] = if (infos[i].eq) |v| v else infos[i].in_values.?[choice[i]];
            }
            try pl.lookup_keys.append(gpa, key);
            if (!advance_choice(choice[0..run], counts[0..run])) break;
        }
    }
    return pl;
}

// ---------------------------------------------------------------------------
// _id fast path
// ---------------------------------------------------------------------------

pub const IdPlan = struct {
    /// Values to look up in the docs map. A single $eq value is a heap copy
    /// owned by this plan; a $in list aliases the filter's array. Freed by
    /// deinit.
    values: []const bson.Value,
    owned: bool,

    pub fn deinit(self: *IdPlan, gpa: std.mem.Allocator) void {
        if (self.owned) gpa.free(self.values);
    }
};

/// Plan for the implicit _id_ index (the docs map). Only applies to a
/// top-level _id equality/$eq/$in clause, and only when the queried value's
/// compare-equivalence class is serialization-canonical. bson.compare calls
/// int32 1, int64 1 and double 1.0 equal (and string/symbol/code "x" equal,
/// and nested variants), but serialize_value produces different map keys —
/// a hash lookup would then miss documents a scan would match.
///
/// The returned plan must be deinit'd: the single-value case is heap-copied
/// so the slice never points into a temporary (ReleaseFast reuses the stack,
/// which turned a dangling anonymous-list pointer into garbage).
pub fn plan_id(gpa: std.mem.Allocator, filter: []const bson.Pair) error{OutOfMemory}!?IdPlan {
    // The first usable _id clause wins; no flattening buffer is needed
    // because nothing is compared across clauses. $and members are searched
    // like top-level pairs, every other operator skipped — same rule as
    // flatten_clauses, and safe for the same reason (the full filter is
    // re-applied to every candidate).
    for (filter) |p| {
        if (p.key.len > 0 and p.key[0] == '$') {
            if (!std.mem.eql(u8, p.key, "$and")) continue;
            const members = switch (p.value) {
                .array => |a| a,
                else => continue,
            };
            for (members) |m| {
                const mp = switch (m) {
                    .doc => |d| d,
                    else => continue,
                };
                if (try plan_id(gpa, mp)) |found| return found;
            }
            continue;
        }
        if (!std.mem.eql(u8, p.key, "_id")) continue;
        if (try id_lookup_values(gpa, p.value)) |lookup| return .{ .values = lookup.values, .owned = lookup.owned };
    }
    return null;
}

const IdLookup = struct {
    values: []const bson.Value,
    owned: bool,
};

/// The map-lookup values for one _id clause, or null when it is not a pure
/// equality/$in of fast-path-safe values. A range is unusable here: the docs
/// map is a hash, not an ordered structure.
fn id_lookup_values(gpa: std.mem.Allocator, v: bson.Value) error{OutOfMemory}!?IdLookup {
    var info = CompInfo{};
    analyze_clause(v, &info);
    if (info.lo != null or info.hi != null) return null;
    if (info.eq) |e| {
        if (!value_fast_path_safe(e)) return null;
        // Heap-copy the single value: a pointer to a stack or anonymous
        // temporary would dangle once this frame returns.
        const buf = try gpa.alloc(bson.Value, 1);
        buf[0] = e;
        return .{ .values = buf[0..1], .owned = true };
    }
    if (info.in_values) |list| {
        for (list) |m| {
            if (!value_fast_path_safe(m)) return null;
        }
        return .{ .values = list, .owned = false };
    }
    return null;
}

/// Whether serialize_value is injective on the value's compare-equivalence
/// class. False for numbers (int32 1 / int64 1 / double 1.0), string/symbol/
/// code (compared equal, serialized with different type tags), opaque
/// values (compared by payload only), and anything containing those.
fn value_fast_path_safe(v: bson.Value) bool {
    return switch (v) {
        .double, .int32, .int64, .string, .symbol, .code, .opaque_val => false,
        .doc => |pairs| blk: {
            for (pairs) |p| {
                if (!value_fast_path_safe(p.value)) break :blk false;
            }
            break :blk true;
        },
        .array => |items| blk: {
            for (items) |it| {
                if (!value_fast_path_safe(it)) break :blk false;
            }
            break :blk true;
        },
        else => true,
    };
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const testing = std.testing;

fn doc_of(pairs: []const bson.Pair) bson.Document {
    return .{ .arena = undefined, .pairs = pairs };
}

fn simple_index(gpa: std.mem.Allocator, paths: []const []const u8, unique: bool, sparse: bool) !Index {
    var keys: [max_index_keys]IndexKey = undefined;
    for (paths, 0..) |p, i| keys[i] = .{ .path = p, .descending = false };
    return Index.init(gpa, "test", keys[0..paths.len], unique, sparse, null);
}

/// Look up ids and compare with the expected set. Entry ids alias the
/// caller's storage, so tests pass stable static byte strings as ids.
fn expect_ids(gpa: std.mem.Allocator, ix: *const Index, key: []const bson.Value, expected: []const []const u8) !void {
    var out: std.ArrayListUnmanaged([]const u8) = .empty;
    defer out.deinit(gpa);
    try ix.lookup_eq(gpa, key, &out);
    std.mem.sort([]const u8, out.items, {}, less_ids);
    try testing.expectEqual(expected.len, out.items.len);
    for (out.items, 0..) |id, i| try testing.expectEqualStrings(expected[i], id);
}

test "entries sort across numeric types and string/null/objectid" {
    const gpa = testing.allocator;
    var ix = try simple_index(gpa, &.{"a"}, false, false);
    defer ix.deinit(gpa);

    const d_int = doc_of(&.{ .{ .key = "_id", .value = .{ .int32 = 1 } }, .{ .key = "a", .value = .{ .int32 = 5 } } });
    const d_dbl = doc_of(&.{ .{ .key = "_id", .value = .{ .int32 = 2 } }, .{ .key = "a", .value = .{ .double = 5.0 } } });
    const d_str = doc_of(&.{ .{ .key = "_id", .value = .{ .int32 = 3 } }, .{ .key = "a", .value = .{ .string = "b" } } });
    const d_nul = doc_of(&.{ .{ .key = "_id", .value = .{ .int32 = 4 } }, .{ .key = "a", .value = .null } });
    const d_oid = doc_of(&.{ .{ .key = "_id", .value = .{ .int32 = 5 } }, .{ .key = "a", .value = .{ .object_id = [_]u8{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11 } } } });
    _ = try ix.add_doc(gpa, &d_int, "i1", true);
    _ = try ix.add_doc(gpa, &d_dbl, "i2", true);
    _ = try ix.add_doc(gpa, &d_str, "i3", true);
    _ = try ix.add_doc(gpa, &d_nul, "i4", true);
    _ = try ix.add_doc(gpa, &d_oid, "i5", true);

    // An int64 query finds both the int32 and double entries: compare-equal.
    try expect_ids(gpa, &ix, &.{.{ .int64 = 5 }}, &.{ "i1", "i2" });
    try expect_ids(gpa, &ix, &.{.null}, &.{"i4"});
    try expect_ids(gpa, &ix, &.{.{ .string = "b" }}, &.{"i3"});
    try expect_ids(gpa, &ix, &.{.{ .object_id = [_]u8{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11 } }}, &.{"i5"});

    // Full order: null, 5, "b", oid — sorted entries respect it.
    try testing.expect(compare_entries(ix.entries.items[0], ix.entries.items[1]) == .lt);
    try testing.expect(compare_entries(ix.entries.items[1], ix.entries.items[2]) == .lt);
    try testing.expect(compare_entries(ix.entries.items[2], ix.entries.items[3]) == .lt);
}

test "missing field is indexed as null; sparse skips the document" {
    const gpa = testing.allocator;
    var ix = try simple_index(gpa, &.{"a"}, false, false);
    defer ix.deinit(gpa);
    const d = doc_of(&.{.{ .key = "_id", .value = .{ .int32 = 1 } }});
    _ = try ix.add_doc(gpa, &d, "m1", true);
    try testing.expectEqual(@as(usize, 1), ix.entries.items.len);
    try expect_ids(gpa, &ix, &.{.null}, &.{"m1"});

    var sp = try simple_index(gpa, &.{"a"}, false, true);
    defer sp.deinit(gpa);
    _ = try sp.add_doc(gpa, &d, "m2", true);
    try testing.expectEqual(@as(usize, 0), sp.entries.items.len);
}

test "multikey expansion indexes the array and its elements" {
    const gpa = testing.allocator;
    var ix = try simple_index(gpa, &.{"tags"}, false, false);
    defer ix.deinit(gpa);

    const d = doc_of(&.{.{ .key = "_id", .value = .{ .int32 = 1 } }, .{ .key = "tags", .value = .{ .array = &.{ .{ .string = "a" }, .{ .string = "b" } } } }});
    _ = try ix.add_doc(gpa, &d, "mk1", true);

    // 3 entries: the array itself, "a", "b".
    try testing.expectEqual(@as(usize, 3), ix.entries.items.len);
    // Element query.
    try expect_ids(gpa, &ix, &.{.{ .string = "a" }}, &.{"mk1"});
    try expect_ids(gpa, &ix, &.{.{ .string = "b" }}, &.{"mk1"});
    // Whole-array equality — the reason arrays are indexed twice.
    try expect_ids(gpa, &ix, &.{.{ .array = &.{ .{ .string = "a" }, .{ .string = "b" } } }}, &.{"mk1"});
    try expect_ids(gpa, &ix, &.{.{ .array = &.{ .{ .string = "b" }, .{ .string = "a" } } }}, &.{});
}

test "per-document dedup keeps {a: [1,1]} under a unique index" {
    const gpa = testing.allocator;
    var ix = try simple_index(gpa, &.{"a"}, true, false);
    defer ix.deinit(gpa);
    const d = doc_of(&.{.{ .key = "_id", .value = .{ .int32 = 1 } }, .{ .key = "a", .value = .{ .array = &.{ .{ .int32 = 1 }, .{ .int32 = 1 } } } }});
    _ = try ix.add_doc(gpa, &d, "d1", true);
    // Entries after dedup: the array itself and one element.
    try testing.expectEqual(@as(usize, 2), ix.entries.items.len);
}

test "parallel arrays are rejected" {
    const gpa = testing.allocator;
    var ix = try simple_index(gpa, &.{ "a", "b" }, false, false);
    defer ix.deinit(gpa);
    const d = doc_of(&.{
        .{ .key = "_id", .value = .{ .int32 = 1 } },
        .{ .key = "a", .value = .{ .array = &.{ .{ .int32 = 1 }, .{ .int32 = 2 } } } },
        .{ .key = "b", .value = .{ .array = &.{ .{ .int32 = 3 }, .{ .int32 = 4 } } } },
    });
    try testing.expectError(error.ParallelArrays, ix.add_doc(gpa, &d, "p1", true));

    // One array path is fine.
    const ok = doc_of(&.{
        .{ .key = "_id", .value = .{ .int32 = 2 } },
        .{ .key = "a", .value = .{ .array = &.{ .{ .int32 = 1 }, .{ .int32 = 2 } } } },
        .{ .key = "b", .value = .{ .int32 = 3 } },
    });
    _ = try ix.add_doc(gpa, &ok, "p2", true);
    try testing.expectEqual(@as(usize, 3), ix.entries.items.len);
}

test "unique conflict across documents, replace of own entries allowed" {
    const gpa = testing.allocator;
    var ix = try simple_index(gpa, &.{"a"}, true, false);
    defer ix.deinit(gpa);

    const d1 = doc_of(&.{ .{ .key = "_id", .value = .{ .int32 = 1 } }, .{ .key = "a", .value = .{ .int32 = 10 } } });
    _ = try ix.add_doc(gpa, &d1, "u1", true);

    const d2 = doc_of(&.{ .{ .key = "_id", .value = .{ .int32 = 2 } }, .{ .key = "a", .value = .{ .int32 = 10 } } });
    try testing.expectError(error.DuplicateKeyIndex, ix.add_doc(gpa, &d2, "u2", true));

    // A replace keeps its own key: remove old entries first (the engine's
    // evict_doc does this), then add the new ones.
    const d1b = doc_of(&.{ .{ .key = "_id", .value = .{ .int32 = 1 } }, .{ .key = "a", .value = .{ .int32 = 20 } } });
    ix.remove_id(gpa, "u1");
    _ = try ix.add_doc(gpa, &d1b, "u1", true);
    try expect_ids(gpa, &ix, &.{.{ .int32 = 20 }}, &.{"u1"});
    try expect_ids(gpa, &ix, &.{.{ .int32 = 10 }}, &.{});
}

test "range bounds inclusive and exclusive" {
    const gpa = testing.allocator;
    var ix = try simple_index(gpa, &.{"a"}, false, false);
    defer ix.deinit(gpa);
    const docs = [_]struct { id: []const u8, a: i32 }{
        .{ .id = "r1", .a = 1 },
        .{ .id = "r2", .a = 2 },
        .{ .id = "r3", .a = 3 },
        .{ .id = "r4", .a = 4 },
        .{ .id = "r5", .a = 5 },
    };
    for (docs) |s| {
        const d = doc_of(&.{ .{ .key = "_id", .value = .{ .int32 = s.a } }, .{ .key = "a", .value = .{ .int32 = s.a } } });
        _ = try ix.add_doc(gpa, &d, s.id, true);
    }

    var out: std.ArrayListUnmanaged([]const u8) = .empty;
    defer out.deinit(gpa);
    // 2 <= a < 4 → {2, 3}
    try ix.lookup_range(gpa, &.{}, .{ .int32 = 2 }, true, .{ .int32 = 4 }, false, &out);
    try testing.expectEqual(@as(usize, 2), out.items.len);
    try testing.expect(std.mem.eql(u8, out.items[0], "r2") or std.mem.eql(u8, out.items[0], "r3"));
    out.clearRetainingCapacity();
    // 2 < a <= 3 → {3}
    try ix.lookup_range(gpa, &.{}, .{ .int32 = 2 }, false, .{ .int32 = 3 }, true, &out);
    try testing.expectEqual(@as(usize, 1), out.items.len);
    try testing.expectEqualStrings("r3", out.items[0]);
    out.clearRetainingCapacity();
    // a > 4 → {5}
    try ix.lookup_range(gpa, &.{}, .{ .int32 = 4 }, false, null, false, &out);
    try testing.expectEqual(@as(usize, 1), out.items.len);
    try testing.expectEqualStrings("r5", out.items[0]);
}

test "empty index and remove_id" {
    const gpa = testing.allocator;
    var ix = try simple_index(gpa, &.{"a"}, false, false);
    defer ix.deinit(gpa);
    var out: std.ArrayListUnmanaged([]const u8) = .empty;
    defer out.deinit(gpa);
    try ix.lookup_eq(gpa, &.{.{ .int32 = 1 }}, &out);
    try testing.expectEqual(@as(usize, 0), out.items.len);

    const d = doc_of(&.{ .{ .key = "_id", .value = .{ .int32 = 1 } }, .{ .key = "a", .value = .{ .int32 = 1 } } });
    _ = try ix.add_doc(gpa, &d, "e1", true);
    ix.remove_id(gpa, "e1");
    try testing.expectEqual(@as(usize, 0), ix.entries.items.len);
    try ix.lookup_eq(gpa, &.{.{ .int32 = 1 }}, &out);
    try testing.expectEqual(@as(usize, 0), out.items.len);
}

test "compound index prefix search and range on the next key" {
    const gpa = testing.allocator;
    var ix = try simple_index(gpa, &.{ "a", "b" }, false, false);
    defer ix.deinit(gpa);

    const id1 = "c1";
    const id2 = "c2";
    const id3 = "c3";
    const specs = [_]struct { id: []const u8, a: i32, b: i32 }{
        .{ .id = id1, .a = 1, .b = 2 },
        .{ .id = id2, .a = 1, .b = 3 },
        .{ .id = id3, .a = 2, .b = 1 },
    };
    for (specs) |s| {
        const d = doc_of(&.{
            .{ .key = "_id", .value = .{ .int32 = s.a } },
            .{ .key = "a", .value = .{ .int32 = s.a } },
            .{ .key = "b", .value = .{ .int32 = s.b } },
        });
        _ = try ix.add_doc(gpa, &d, s.id, true);
    }

    // Prefix on a only.
    try expect_ids(gpa, &ix, &.{.{ .int32 = 1 }}, &.{ "c1", "c2" });
    // Full key.
    try expect_ids(gpa, &ix, &.{ .{ .int32 = 1 }, .{ .int32 = 3 } }, &.{"c2"});
    try expect_ids(gpa, &ix, &.{ .{ .int32 = 2 }, .{ .int32 = 1 } }, &.{"c3"});
    // Range on the next key: a == 1 and 2 <= b <= 3.
    var out: std.ArrayListUnmanaged([]const u8) = .empty;
    defer out.deinit(gpa);
    try ix.lookup_range(gpa, &.{.{ .int32 = 1 }}, .{ .int32 = 2 }, true, .{ .int32 = 3 }, true, &out);
    try testing.expectEqual(@as(usize, 2), out.items.len);
    try testing.expect(std.mem.eql(u8, out.items[0], "c1") or std.mem.eql(u8, out.items[0], "c2"));
}

test "remove_doc leaves the index identical to a full scan removal" {
    // remove_doc finds entries by regenerating them from the document
    // instead of scanning for the id. If regeneration ever disagreed with
    // what was inserted, entries would be left behind and the index would
    // silently return stale ids -- so check it against the scan directly,
    // over documents that exercise multikey arrays, missing fields and
    // duplicate values.
    const gpa = testing.allocator;
    var prng = std.Random.DefaultPrng.init(0xDEADBEEF);
    const rand = prng.random();

    for ([_]bool{ false, true }) |sparse| {
        var by_doc = try simple_index(gpa, &.{ "a", "b" }, false, sparse);
        defer by_doc.deinit(gpa);
        var by_scan = try simple_index(gpa, &.{ "a", "b" }, false, sparse);
        defer by_scan.deinit(gpa);

        const n = 120;
        var ids: std.ArrayListUnmanaged([]u8) = .empty;
        defer {
            for (ids.items) |x| gpa.free(x);
            ids.deinit(gpa);
        }
        var arrays: [n][3]bson.Value = undefined;
        var pairs: [n][2]bson.Pair = undefined;
        var docs: [n]bson.Document = undefined;

        for (0..n) |i| {
            const id = try std.fmt.allocPrint(gpa, "id{d}", .{i});
            try ids.append(gpa, id);
            const shape = rand.intRangeAtMost(u8, 0, 3);
            const av = rand.intRangeAtMost(i32, 0, 3);
            var np: usize = 0;
            switch (shape) {
                // A plain value.
                0 => {
                    pairs[i][0] = .{ .key = "a", .value = .{ .int32 = av } };
                    pairs[i][1] = .{ .key = "b", .value = .{ .int32 = rand.intRangeAtMost(i32, 0, 3) } };
                    np = 2;
                },
                // Multikey: an array, sometimes with repeats.
                1 => {
                    arrays[i] = .{ .{ .int32 = av }, .{ .int32 = av }, .{ .int32 = av + 1 } };
                    pairs[i][0] = .{ .key = "a", .value = .{ .array = arrays[i][0..3] } };
                    pairs[i][1] = .{ .key = "b", .value = .{ .int32 = rand.intRangeAtMost(i32, 0, 3) } };
                    np = 2;
                },
                // Missing "b": indexed as null, or skipped when sparse.
                2 => {
                    pairs[i][0] = .{ .key = "a", .value = .{ .int32 = av } };
                    np = 1;
                },
                // Missing both.
                else => np = 0,
            }
            docs[i] = doc_of(pairs[i][0..np]);
            try by_doc.append_doc_entries(gpa, &docs[i], id);
            try by_scan.append_doc_entries(gpa, &docs[i], id);
        }
        _ = try by_doc.finish_bulk(false);
        _ = try by_scan.finish_bulk(false);
        try testing.expectEqual(by_scan.entries.items.len, by_doc.entries.items.len);

        // Remove in a shuffled order, so removals interleave rather than
        // peeling the array from one end.
        var order: [n]usize = undefined;
        for (0..n) |i| order[i] = i;
        rand.shuffle(usize, &order);

        for (order) |i| {
            by_doc.remove_doc(gpa, &docs[i], ids.items[i]);
            by_scan.remove_id(gpa, ids.items[i]);

            testing.expectEqual(by_scan.entries.items.len, by_doc.entries.items.len) catch |err| {
                std.debug.print("sparse={} after removing doc {d}: scan left {d}, remove_doc left {d}\n", .{
                    sparse, i, by_scan.entries.items.len, by_doc.entries.items.len,
                });
                return err;
            };
            for (by_doc.entries.items, by_scan.entries.items) |x, y| {
                try testing.expect(std.mem.eql(u8, x.key, y.key));
                try testing.expect(std.mem.eql(u8, x.id, y.id));
            }
        }
        try testing.expectEqual(@as(usize, 0), by_doc.entries.items.len);
    }
}

test "lookup_range matches a brute-force filter over random data" {
    const gpa = testing.allocator;

    // lookup_range binary-searches both ends instead of scanning the
    // equality band. Bounds like that are easy to get subtly wrong at the
    // inclusive/exclusive edges and where the band ends, so check the whole
    // result set against the definition rather than spot-checking.
    var prng = std.Random.DefaultPrng.init(0x5eed_1234);
    const rand = prng.random();

    var ids: std.ArrayListUnmanaged([]u8) = .empty;
    defer {
        for (ids.items) |s| gpa.free(s);
        ids.deinit(gpa);
    }

    var ix = try simple_index(gpa, &.{ "a", "b" }, false, false);
    defer ix.deinit(gpa);

    // Deliberately few distinct values so equal keys, and therefore the
    // boundaries between them, come up constantly.
    const n = 400;
    var facts: [n]struct { a: i32, b: i32 } = undefined;
    for (0..n) |i| {
        const a = rand.intRangeAtMost(i32, 0, 4);
        const b = rand.intRangeAtMost(i32, 0, 9);
        facts[i] = .{ .a = a, .b = b };
        const id = try std.fmt.allocPrint(gpa, "id{d}", .{i});
        try ids.append(gpa, id);
        const d = doc_of(&.{
            .{ .key = "_id", .value = .{ .int32 = @intCast(i) } },
            .{ .key = "a", .value = .{ .int32 = a } },
            .{ .key = "b", .value = .{ .int32 = b } },
        });
        try ix.append_doc_entries(gpa, &d, id);
    }
    _ = try ix.finish_bulk(false);

    var out: std.ArrayListUnmanaged([]const u8) = .empty;
    defer out.deinit(gpa);

    for (0..600) |case| {
        const a = rand.intRangeAtMost(i32, 0, 4);
        const lo_v = rand.intRangeAtMost(i32, -1, 10);
        const hi_v = rand.intRangeAtMost(i32, -1, 10);
        const lo_incl = rand.boolean();
        const hi_incl = rand.boolean();
        const use_lo = rand.boolean();
        const use_hi = rand.boolean();

        out.clearRetainingCapacity();
        try ix.lookup_range(
            gpa,
            &.{.{ .int32 = a }},
            if (use_lo) .{ .int32 = lo_v } else null,
            lo_incl,
            if (use_hi) .{ .int32 = hi_v } else null,
            hi_incl,
            &out,
        );

        var expected: usize = 0;
        for (facts, 0..) |f, i| {
            _ = i;
            if (f.a != a) continue;
            if (use_lo) {
                if (f.b < lo_v) continue;
                if (f.b == lo_v and !lo_incl) continue;
            }
            if (use_hi) {
                if (f.b > hi_v) continue;
                if (f.b == hi_v and !hi_incl) continue;
            }
            expected += 1;
        }
        testing.expectEqual(expected, out.items.len) catch |err| {
            std.debug.print(
                "case {d}: a={d} lo={?d} incl={} hi={?d} incl={}\n",
                .{ case, a, if (use_lo) lo_v else null, lo_incl, if (use_hi) hi_v else null, hi_incl },
            );
            return err;
        };
    }
}

test "id fast path guards and $in" {
    // plan_id may heap-copy the single value; run it through the allocator
    // and free. The helper asserts on whether a plan was produced.
    const gpa = testing.allocator;
    const plans = struct {
        fn has(pairs: []const bson.Pair) !bool {
            var p = try plan_id(gpa, pairs);
            defer if (p) |*pl| pl.deinit(gpa);
            return p != null;
        }
    };
    // Numbers never use the fast path (compare-equal but serialize-different).
    try testing.expect(!try plans.has(&.{.{ .key = "_id", .value = .{ .int32 = 1 } }}));
    // Strings are skipped too: a stored symbol/code _id compare-equals a
    // string query but serializes differently.
    try testing.expect(!try plans.has(&.{.{ .key = "_id", .value = .{ .string = "x" } }}));
    // Truly canonical values (bool, ObjectId) do use it.
    try testing.expect(try plans.has(&.{.{ .key = "_id", .value = .{ .bool = true } }}));
    const oid = [_]u8{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12 };
    try testing.expect(try plans.has(&.{.{ .key = "_id", .value = .{ .object_id = oid } }}));
    // $in with a number member is skipped.
    const mixed = [_]bson.Pair{.{ .key = "_id", .value = .{ .doc = &.{
        .{ .key = "$in", .value = .{ .array = &.{ .{ .bool = true }, .{ .int32 = 1 } } } },
    } } }};
    try testing.expect(!try plans.has(&mixed));
    const safe_in = [_]bson.Pair{.{ .key = "_id", .value = .{ .doc = &.{
        .{ .key = "$in", .value = .{ .array = &.{ .{ .bool = true }, .{ .bool = false } } } },
    } } }};
    try testing.expect(try plans.has(&safe_in));
    // $and members count as top-level.
    const and_f = [_]bson.Pair{.{ .key = "$and", .value = .{ .array = &.{
        .{ .doc = &.{.{ .key = "_id", .value = .{ .bool = true } }} },
    } } }};
    try testing.expect(try plans.has(&and_f));
    // $or is not usable for the fast path.
    const or_f = [_]bson.Pair{.{ .key = "$or", .value = .{ .array = &.{
        .{ .doc = &.{.{ .key = "_id", .value = .{ .bool = true } }} },
    } } }};
    try testing.expect(!try plans.has(&or_f));
    // A doc containing a number is not fast-path safe.
    const doc_id = [_]bson.Pair{.{ .key = "_id", .value = .{ .doc = &.{.{ .key = "n", .value = .{ .int32 = 1 } }} } }};
    try testing.expect(!try plans.has(&doc_id));
    // A doc containing a string is unsafe too (string/symbol/code class).
    const doc_str = [_]bson.Pair{.{ .key = "_id", .value = .{ .doc = &.{.{ .key = "n", .value = .{ .string = "x" } }} } }};
    try testing.expect(!try plans.has(&doc_str));
    // A doc of canonical values is safe.
    const doc_safe = [_]bson.Pair{.{ .key = "_id", .value = .{ .doc = &.{.{ .key = "n", .value = .{ .bool = true } }} } }};
    try testing.expect(try plans.has(&doc_safe));
    // The single-value plan owns a usable copy: the ObjectId must read back
    // exactly (this is the ReleaseFast regression the fix guards — a dangling
    // pointer read back as garbage).
    var p = try plan_id(gpa, &.{.{ .key = "_id", .value = .{ .object_id = oid } }});
    defer if (p) |*pl| pl.deinit(gpa);
    try testing.expect(p != null);
    try testing.expectEqualSlices(u8, &oid, &p.?.values[0].object_id);
}

test "TTL spec round-trips through write_spec and compares in spec_equal" {
    const gpa = testing.allocator;
    const spec = doc_of(&.{
        .{ .key = "key", .value = .{ .doc = &.{.{ .key = "expireAt", .value = .{ .int32 = 1 } }} } },
        .{ .key = "name", .value = .{ .string = "expireAt_1" } },
        // A driver sends a plain JS number as a double.
        .{ .key = "expireAfterSeconds", .value = .{ .double = 60.0 } },
    });
    var ix = try parse_spec(gpa, &spec);
    defer ix.deinit(gpa);
    try testing.expectEqual(@as(?i64, 60), ix.ttl);

    // Serialize and reparse: the log/compaction path.
    var bytes: std.ArrayListUnmanaged(u8) = .empty;
    defer bytes.deinit(gpa);
    try ix.write_spec(gpa, &bytes);
    var reparsed_doc = try bson.Document.parse(gpa, bytes.items);
    defer reparsed_doc.deinit();
    try testing.expectEqual(@as(i32, 60), reparsed_doc.get("expireAfterSeconds").?.int32);
    var ix2 = try parse_spec(gpa, &reparsed_doc);
    defer ix2.deinit(gpa);
    try testing.expect(Index.spec_equal(&ix, &ix2));

    // Same name and key, different expiry: not the same spec (the command
    // layer turns this into IndexOptionsConflict).
    const other = doc_of(&.{
        .{ .key = "key", .value = .{ .doc = &.{.{ .key = "expireAt", .value = .{ .int32 = 1 } }} } },
        .{ .key = "name", .value = .{ .string = "expireAt_1" } },
        .{ .key = "expireAfterSeconds", .value = .{ .int32 = 90 } },
    });
    var ix3 = try parse_spec(gpa, &other);
    defer ix3.deinit(gpa);
    try testing.expect(!Index.spec_equal(&ix, &ix3));

    // The largest legal expiry, arriving as an int64, still round-trips as
    // an int32 — the only type this ever emits.
    const big = doc_of(&.{
        .{ .key = "key", .value = .{ .doc = &.{.{ .key = "expireAt", .value = .{ .int32 = 1 } }} } },
        .{ .key = "expireAfterSeconds", .value = .{ .int64 = max_expire_after_seconds } },
    });
    var ix_big = try parse_spec(gpa, &big);
    defer ix_big.deinit(gpa);
    bytes.clearRetainingCapacity();
    try ix_big.write_spec(gpa, &bytes);
    var big_doc = try bson.Document.parse(gpa, bytes.items);
    defer big_doc.deinit();
    try testing.expectEqual(@as(i32, 2147483647), big_doc.get("expireAfterSeconds").?.int32);
    var ix_big2 = try parse_spec(gpa, &big_doc);
    defer ix_big2.deinit(gpa);
    try testing.expectEqual(@as(?i64, max_expire_after_seconds), ix_big2.ttl);

    // No option at all: ttl null, and nothing emitted (old logs reparse
    // unchanged).
    const plain = doc_of(&.{
        .{ .key = "key", .value = .{ .doc = &.{.{ .key = "expireAt", .value = .{ .int32 = 1 } }} } },
    });
    var ix4 = try parse_spec(gpa, &plain);
    defer ix4.deinit(gpa);
    try testing.expect(ix4.ttl == null);
    bytes.clearRetainingCapacity();
    try ix4.write_spec(gpa, &bytes);
    var plain_doc = try bson.Document.parse(gpa, bytes.items);
    defer plain_doc.deinit();
    try testing.expect(plain_doc.get("expireAfterSeconds") == null);
}

test "TTL spec rejects compound keys and bad expireAfterSeconds" {
    const gpa = testing.allocator;
    const compound = doc_of(&.{
        .{ .key = "key", .value = .{ .doc = &.{
            .{ .key = "a", .value = .{ .int32 = 1 } },
            .{ .key = "b", .value = .{ .int32 = 1 } },
        } } },
        .{ .key = "expireAfterSeconds", .value = .{ .int32 = 60 } },
    });
    try testing.expectError(error.TtlOnCompoundIndex, parse_spec(gpa, &compound));

    const bad = [_]bson.Value{
        .{ .int32 = -1 },
        .{ .int64 = -1 },
        .{ .double = -0.5 },
        .{ .double = 1.5 },
        // Past MongoDB's bound, as an int and as a double (1e19 would also
        // overflow the conversion, which the range check runs before).
        .{ .int64 = max_expire_after_seconds + 1 },
        .{ .double = 3e9 },
        .{ .double = 1e19 },
        .{ .double = std.math.inf(f64) },
        .{ .double = std.math.nan(f64) },
        .{ .string = "60" },
        .{ .bool = true },
        .null,
    };
    for (bad) |v| {
        const spec = doc_of(&.{
            .{ .key = "key", .value = .{ .doc = &.{.{ .key = "expireAt", .value = .{ .int32 = 1 } }} } },
            .{ .key = "expireAfterSeconds", .value = v },
        });
        try testing.expectError(error.InvalidExpireAfterSeconds, parse_spec(gpa, &spec));
    }

    // 0 is legal: expire at exactly the stored instant.
    const zero = doc_of(&.{
        .{ .key = "key", .value = .{ .doc = &.{.{ .key = "expireAt", .value = .{ .int32 = 1 } }} } },
        .{ .key = "expireAfterSeconds", .value = .{ .int32 = 0 } },
    });
    var ix = try parse_spec(gpa, &zero);
    defer ix.deinit(gpa);
    try testing.expectEqual(@as(?i64, 0), ix.ttl);
    // The default name still comes from the key pattern.
    try testing.expectEqualStrings("expireAt_1", ix.name);
}

test "planner picks eq run, ranges, and bails on sparse null" {
    const gpa = testing.allocator;
    var ix = try simple_index(gpa, &.{ "a", "b" }, false, false);
    defer ix.deinit(gpa);
    var sp = try simple_index(gpa, &.{ "a", "b" }, false, true);
    defer sp.deinit(gpa);

    // {a: 1, b: 2} → full-key equality.
    {
        const f = [_]bson.Pair{
            .{ .key = "a", .value = .{ .int32 = 1 } },
            .{ .key = "b", .value = .{ .int32 = 2 } },
        };
        var p = (try plan(gpa, &.{ix}, &f, &.{})).?;
        defer p.deinit(gpa);
        try testing.expectEqual(@as(usize, 2), p.key_len());
        try testing.expect(p.lo == null and p.hi == null);
    }
    // {a: 1, b: {$gt: 2}} → equality run of 1 + range on the next key.
    {
        const f = [_]bson.Pair{
            .{ .key = "a", .value = .{ .int32 = 1 } },
            .{ .key = "b", .value = .{ .doc = &.{.{ .key = "$gt", .value = .{ .int32 = 2 } }} } },
        };
        var p = (try plan(gpa, &.{ix}, &f, &.{})).?;
        defer p.deinit(gpa);
        try testing.expectEqual(@as(usize, 1), p.key_len());
        try testing.expect(p.hi == null and p.lo != null and !p.lo_incl);
    }
    // {a: 1} only → prefix run of 1.
    {
        const f = [_]bson.Pair{.{ .key = "a", .value = .{ .int32 = 1 } }};
        var p = (try plan(gpa, &.{ix}, &f, &.{})).?;
        defer p.deinit(gpa);
        try testing.expectEqual(@as(usize, 1), p.key_len());
    }
    // Pure range on the first key → key_len 0 with a bound.
    {
        const f = [_]bson.Pair{.{ .key = "a", .value = .{ .doc = &.{.{ .key = "$gte", .value = .{ .int32 = 1 } }} } }};
        var p = (try plan(gpa, &.{ix}, &f, &.{})).?;
        defer p.deinit(gpa);
        try testing.expectEqual(@as(usize, 0), p.key_len());
        try testing.expect(p.lo != null and p.lo_incl);
    }
    // Unusable filter → no plan.
    {
        const f = [_]bson.Pair{.{ .key = "a", .value = .{ .doc = &.{.{ .key = "$regex", .value = .{ .string = "^x" } }} } }};
        try testing.expect((try plan(gpa, &.{ix}, &f, &.{})) == null);
        const or_f = [_]bson.Pair{.{ .key = "$or", .value = .{ .array = &.{
            .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} },
        } } }};
        try testing.expect((try plan(gpa, &.{ix}, &or_f, &.{})) == null);
    }
    // Sparse index bails on a null component.
    {
        const f = [_]bson.Pair{.{ .key = "a", .value = .null }};
        try testing.expect((try plan(gpa, &.{sp}, &f, &.{})) == null);
        // Non-sparse is fine with null.
        var p = (try plan(gpa, &.{ix}, &f, &.{})).?;
        defer p.deinit(gpa);
        try testing.expect(p.key_len() == 1);
        // A null inside $in bails too.
        const fin = [_]bson.Pair{.{ .key = "a", .value = .{ .doc = &.{.{ .key = "$in", .value = .{ .array = &.{ .{ .int32 = 1 }, .null } } }} } }};
        try testing.expect((try plan(gpa, &.{sp}, &fin, &.{})) == null);
    }
    // $in cartesian product is capped.
    {
        var members: [20]bson.Value = undefined;
        for (0..20) |j| members[j] = .{ .int32 = @intCast(j) };
        const f = [_]bson.Pair{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$in", .value = .{ .array = &members } }} } },
            .{ .key = "b", .value = .{ .doc = &.{.{ .key = "$in", .value = .{ .array = &members } }} } },
        };
        // 20 * 20 = 400 > 100 → fall back to a scan.
        try testing.expect((try plan(gpa, &.{ix}, &f, &.{})) == null);
    }
}
