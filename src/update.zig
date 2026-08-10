//! Update operators: $set, $unset, $inc, $push, $pull, $rename with
//! dot-path navigation. Mutates the document's pairs in place, allocating
//! from the document's own arena.

const std = @import("std");
const bson = @import("bson.zig");
const query = @import("query.zig");

pub const UpdateError = error{
    ImmutableId,
    InvalidUpdate,
    /// A `$`, `$[]` or `$[<identifier>]` segment: MongoDB's three ways of
    /// saying "descend into this array", none of them implemented here.
    PositionalUnsupported,
    /// A non-numeric segment applied to an array, which is never a field to
    /// create. mongod's `PathNotViable`.
    PathNotViable,
    OutOfMemory,
};

/// Which path a refusal was about, so the reply can name it instead of saying
/// "bad update". Borrowed from the update document, which outlives the call.
pub const Diagnostic = struct {
    path: []const u8 = "",
    segment: []const u8 = "",
};

fn note(diag: ?*Diagnostic, path: []const u8, segment: []const u8) void {
    if (diag) |d| d.* = .{ .path = path, .segment = segment };
}

/// `$`, `$[]` and `$[<identifier>]` -- the three spellings of "descend into
/// this array".
///
/// None is implemented, and until they are each has to be refused rather than
/// walked. `set_path` used to reach the array, fail to read the segment as an
/// index, and overwrite the array with a document keyed by the segment's
/// literal text: `{$set: {"y.$[i].b": 2}}` turned `y: [{b: 3}, {b: 1}]` into
/// `y: {"$[i]": {"b": 2}}` and answered ok: 1. Every element was discarded,
/// under every operator -- `$inc` stored its operand rather than incrementing.
fn is_positional(seg: []const u8) bool {
    if (std.mem.eql(u8, seg, "$")) return true;
    return seg.len >= 3 and std.mem.startsWith(u8, seg, "$[") and seg[seg.len - 1] == ']';
}

const max_path_segments = 16;

/// Whether an update document is a *replacement* rather than a set of
/// operators. MongoDB decides on the first field and nothing else: a
/// `$`-prefixed one means operators. An empty document is a replacement, and a
/// legal one -- it strips every field but `_id`.
///
/// This distinction is the whole of `replaceOne`, `findOneAndReplace` and
/// `bulkWrite`'s `replaceOne`. Without it `apply` rejected every update whose
/// first key was not `$`-prefixed, so all three failed with "bad update".
pub fn is_replacement(pairs: []const bson.Pair) bool {
    if (pairs.len == 0) return true;
    return !is_operator_key(pairs[0].key);
}

fn is_operator_key(key: []const u8) bool {
    return key.len > 0 and key[0] == '$';
}

/// Apply an update document to `doc`: a replacement, or a set of operators.
pub fn apply(
    doc: *bson.Document,
    update: *const bson.Document,
    diag: ?*Diagnostic,
) UpdateError!void {
    // A replacement carries data, not paths, so nothing below applies to it --
    // which is also why mongod ignores `arrayFilters` alongside one, the single
    // case out of seventeen where this server already agreed with it.
    if (is_replacement(update.pairs)) return apply_replacement(doc, update.pairs);
    try reject_positional(update.pairs, diag);
    const arena = doc.arena.allocator();
    var pairs = try copy_to_list(bson.Pair, arena, doc.pairs);
    for (update.pairs) |op| {
        // The first field decided this is an operator update, so a field that
        // is not one is a mixed document -- which MongoDB rejects rather than
        // guessing at.
        if (!is_operator_key(op.key)) return error.InvalidUpdate;
        try apply_operator(arena, &pairs, op.key, op.value, diag);
    }
    doc.pairs = try pairs.toOwnedSlice(arena);
}

/// Refuse every positional path in the update before any of it is applied.
///
/// Up front rather than at the point of use, because one update names several
/// paths: checking as we walk would refuse the third path having already
/// rewritten what the first two named. The caller discards its copy on error
/// either way, so this is not what makes the refusal safe -- it is what makes
/// the refusal *about the update* rather than about however far a walk got.
fn reject_positional(update: []const bson.Pair, diag: ?*Diagnostic) UpdateError!void {
    for (update) |op| {
        const ops = doc_pairs(op.value) orelse continue;
        for (ops) |p| {
            try reject_positional_path(p.key, diag);
            // `$rename`'s destination is a path too, and it is the *value*.
            if (std.mem.eql(u8, op.key, "$rename") and p.value == .string) {
                try reject_positional_path(p.value.string, diag);
            }
        }
    }
}

fn reject_positional_path(path: []const u8, diag: ?*Diagnostic) UpdateError!void {
    var it = std.mem.splitScalar(u8, path, '.');
    while (it.next()) |seg| {
        if (!is_positional(seg)) continue;
        note(diag, path, seg);
        return error.PositionalUnsupported;
    }
}

/// Replace every field of `doc` with `replacement`'s, except `_id`.
///
/// `_id` is immutable, so it survives and keeps its position at the front (which
/// is also where MongoDB stores it, and what the `_id_` index descends on). A
/// replacement carrying an `_id` is allowed only when it is the *same* `_id`;
/// anything else is an attempt to change a document's identity by rewriting it.
///
/// `doc` may legitimately have no `_id` yet: that is the upsert path, where the
/// caller has seeded the document from the filter's equalities and `insert`
/// generates an ObjectId afterwards. Then the replacement's own `_id`, if it has
/// one, is what the new document gets.
fn apply_replacement(doc: *bson.Document, replacement: []const bson.Pair) UpdateError!void {
    const arena = doc.arena.allocator();
    const old_id = doc.get("_id");

    var pairs: std.ArrayListUnmanaged(bson.Pair) = .empty;
    errdefer pairs.deinit(arena);
    try pairs.ensureTotalCapacity(arena, replacement.len + 1);

    if (old_id) |id| {
        try pairs.append(arena, .{
            .key = try arena.dupe(u8, "_id"),
            .value = try bson.copy_value(arena, id),
        });
    }
    for (replacement) |p| {
        // A replacement is data, not instructions. `{$set: {...}}` reaching here
        // would mean the first field was not an operator and a later one was,
        // i.e. a mixed document.
        if (is_operator_key(p.key)) return error.InvalidUpdate;
        if (std.mem.eql(u8, p.key, "_id")) {
            if (old_id) |id| {
                if (bson.compare(id, p.value) != .eq) return error.ImmutableId;
                continue; // already at the front
            }
            // No stored `_id`: this replacement supplies it.
            try pairs.insert(arena, 0, .{
                .key = try arena.dupe(u8, "_id"),
                .value = try bson.copy_value(arena, p.value),
            });
            continue;
        }
        try pairs.append(arena, .{
            .key = try arena.dupe(u8, p.key),
            .value = try bson.copy_value(arena, p.value),
        });
    }
    doc.pairs = try pairs.toOwnedSlice(arena);
}

fn apply_operator(
    arena: std.mem.Allocator,
    pairs: *std.ArrayListUnmanaged(bson.Pair),
    op: []const u8,
    value: bson.Value,
    diag: ?*Diagnostic,
) UpdateError!void {
    if (std.mem.eql(u8, op, "$set")) {
        const ops = doc_pairs(value) orelse return error.InvalidUpdate;
        for (ops) |p| {
            if (std.mem.eql(u8, p.key, "_id")) return error.ImmutableId;
            var segs: [max_path_segments][]const u8 = undefined;
            const n = split_path(p.key, &segs) orelse return error.InvalidUpdate;
            try set_path(arena, pairs, segs[0..n], try bson.copy_value(arena, p.value), p.key, diag);
        }
        return;
    }
    if (std.mem.eql(u8, op, "$unset")) {
        const ops = doc_pairs(value) orelse return error.InvalidUpdate;
        for (ops) |p| {
            var segs: [max_path_segments][]const u8 = undefined;
            const n = split_path(p.key, &segs) orelse continue;
            unset_path(arena, pairs, segs[0..n]);
        }
        return;
    }
    if (std.mem.eql(u8, op, "$inc")) {
        const ops = doc_pairs(value) orelse return error.InvalidUpdate;
        for (ops) |p| {
            var segs: [max_path_segments][]const u8 = undefined;
            const n = split_path(p.key, &segs) orelse return error.InvalidUpdate;
            const current = get_value(pairs.items, segs[0..n]) orelse bson.Value{ .int32 = 0 };
            if (!current.is_number() or !p.value.is_number()) return error.InvalidUpdate;
            const sum = try numeric_add(current, p.value);
            try set_path(arena, pairs, segs[0..n], sum, p.key, diag);
        }
        return;
    }
    if (std.mem.eql(u8, op, "$push")) {
        const ops = doc_pairs(value) orelse return error.InvalidUpdate;
        for (ops) |p| {
            var segs: [max_path_segments][]const u8 = undefined;
            const n = split_path(p.key, &segs) orelse return error.InvalidUpdate;
            const current_opt = get_value(pairs.items, segs[0..n]);
            var items: std.ArrayListUnmanaged(bson.Value) = .empty;
            defer items.deinit(arena);
            if (current_opt) |current| {
                switch (current) {
                    .array => |arr| try items.appendSlice(arena, arr),
                    .null => {},
                    else => return error.InvalidUpdate, // non-array field
                }
            }
            if (p.value == .doc) {
                if (bson.get_pair(p.value.doc, "$each")) |each| {
                    const arr = switch (each) {
                        .array => |a| a,
                        else => return error.InvalidUpdate,
                    };
                    for (arr) |item| try items.append(arena, try bson.copy_value(arena, item));
                    try set_path(arena, pairs, segs[0..n], .{ .array = try items.toOwnedSlice(arena) }, p.key, diag);
                    continue;
                }
            }
            try items.append(arena, try bson.copy_value(arena, p.value));
            try set_path(arena, pairs, segs[0..n], .{ .array = try items.toOwnedSlice(arena) }, p.key, diag);
        }
        return;
    }
    if (std.mem.eql(u8, op, "$pull")) {
        const ops = doc_pairs(value) orelse return error.InvalidUpdate;
        for (ops) |p| {
            var segs: [max_path_segments][]const u8 = undefined;
            const n = split_path(p.key, &segs) orelse return error.InvalidUpdate;
            const current = get_value(pairs.items, segs[0..n]) orelse continue;
            const arr = switch (current) {
                .array => |a| a,
                else => return error.InvalidUpdate,
            };
            var items: std.ArrayListUnmanaged(bson.Value) = .empty;
            defer items.deinit(arena);
            for (arr) |elem| {
                if (!pull_matches(arena, p.value, elem)) {
                    try items.append(arena, elem);
                }
            }
            try set_path(arena, pairs, segs[0..n], .{ .array = try items.toOwnedSlice(arena) }, p.key, diag);
        }
        return;
    }
    if (std.mem.eql(u8, op, "$rename")) {
        const ops = doc_pairs(value) orelse return error.InvalidUpdate;
        for (ops) |p| {
            if (p.value != .string) return error.InvalidUpdate;
            if (std.mem.eql(u8, p.key, "_id") or std.mem.eql(u8, p.value.string, "_id")) return error.ImmutableId;
            var old_segs: [max_path_segments][]const u8 = undefined;
            const old_n = split_path(p.key, &old_segs) orelse return error.InvalidUpdate;
            const v = get_value(pairs.items, old_segs[0..old_n]) orelse continue; // no-op when absent
            unset_path(arena, pairs, old_segs[0..old_n]);
            var new_segs: [max_path_segments][]const u8 = undefined;
            const new_n = split_path(p.value.string, &new_segs) orelse return error.InvalidUpdate;
            try set_path(arena, pairs, new_segs[0..new_n], v, p.value.string, diag);
        }
        return;
    }
    return error.InvalidUpdate;
}

fn doc_pairs(v: bson.Value) ?[]const bson.Pair {
    return switch (v) {
        .doc => |pairs| pairs,
        else => null,
    };
}

fn split_path(path: []const u8, out: *[max_path_segments][]const u8) ?usize {
    var n: usize = 0;
    var it = std.mem.splitScalar(u8, path, '.');
    while (it.next()) |seg| {
        if (n >= max_path_segments) return null;
        out[n] = seg;
        n += 1;
    }
    return n;
}

fn parse_index(seg: []const u8) ?usize {
    return std.fmt.parseInt(usize, seg, 10) catch null;
}

/// Shallow-copy a slice into a growable list backed by `arena`.
fn copy_to_list(
    comptime T: type,
    arena: std.mem.Allocator,
    items: []const T,
) UpdateError!std.ArrayListUnmanaged(T) {
    var out: std.ArrayListUnmanaged(T) = .empty;
    errdefer out.deinit(arena);
    try out.appendSlice(arena, items);
    return out;
}

const find_pair = bson.get_pair_index;

fn get_value(pairs: []const bson.Pair, segs: []const []const u8) ?bson.Value {
    const idx = find_pair(pairs, segs[0]) orelse return null;
    if (segs.len == 1) return pairs[idx].value;
    return switch (pairs[idx].value) {
        .doc => |sub| get_value(sub, segs[1..]),
        .array => |arr| blk: {
            const index = parse_index(segs[1]) orelse break :blk null;
            if (index >= arr.len) break :blk null;
            if (segs.len == 2) break :blk arr[index];
            break :blk switch (arr[index]) {
                .doc => |sub| get_value(sub, segs[2..]),
                else => null,
            };
        },
        else => null,
    };
}

fn set_path(
    arena: std.mem.Allocator,
    pairs: *std.ArrayListUnmanaged(bson.Pair),
    segs: []const []const u8,
    value: bson.Value,
    path: []const u8,
    diag: ?*Diagnostic,
) UpdateError!void {
    if (segs.len == 1) {
        if (find_pair(pairs.items, segs[0])) |idx| {
            pairs.items[idx].value = value;
        } else {
            try pairs.append(arena, .{ .key = try arena.dupe(u8, segs[0]), .value = value });
        }
        return;
    }
    const idx = find_pair(pairs.items, segs[0]) orelse {
        const is_array = parse_index(segs[1]) != null;
        try pairs.append(arena, .{ .key = try arena.dupe(u8, segs[0]), .value = if (is_array) .{ .array = &.{} } else .{ .doc = &.{} } });
        return set_path(arena, pairs, segs, value, path, diag);
    };
    switch (pairs.items[idx].value) {
        .doc => |sub| {
            var sub_pairs = try copy_to_list(bson.Pair, arena, sub);
            defer sub_pairs.deinit(arena);
            try set_path(arena, &sub_pairs, segs[1..], value, path, diag);
            pairs.items[idx].value = .{ .doc = try sub_pairs.toOwnedSlice(arena) };
        },
        .array => |arr| {
            const index = parse_index(segs[1]) orelse {
                // A non-numeric segment under an array is never a field to
                // create. This branch used to read "treat as non-array:
                // replace with a doc" and did exactly that -- `y.nope.b`
                // turned `y: [{b: 3}]` into `y: {nope: {b: 2}}`, discarding
                // every element and answering ok: 1. mongod refuses with
                // PathNotViable and leaves the document alone.
                //
                // The positional spellings took this same branch and are the
                // reason it was found; they are refused earlier, by
                // `reject_positional`. What reaches here is the rest of the
                // class: a plain field name, and a `$`-prefixed one that is
                // not positional.
                note(diag, path, segs[1]);
                return error.PathNotViable;
            };
            var items = try copy_to_list(bson.Value, arena, arr);
            defer items.deinit(arena);
            if (index >= items.items.len) {
                try items.appendNTimes(arena, .null, index + 1 - items.items.len);
            }
            if (segs.len == 2) {
                items.items[index] = value;
            } else {
                switch (items.items[index]) {
                    .doc => |sub| {
                        var sub_pairs = try copy_to_list(bson.Pair, arena, sub);
                        defer sub_pairs.deinit(arena);
                        try set_path(arena, &sub_pairs, segs[2..], value, path, diag);
                        items.items[index] = .{ .doc = try sub_pairs.toOwnedSlice(arena) };
                    },
                    else => {
                        var sub_pairs: std.ArrayListUnmanaged(bson.Pair) = .empty;
                        defer sub_pairs.deinit(arena);
                        try set_path(arena, &sub_pairs, segs[2..], value, path, diag);
                        items.items[index] = .{ .doc = try sub_pairs.toOwnedSlice(arena) };
                    },
                }
            }
            pairs.items[idx].value = .{ .array = try items.toOwnedSlice(arena) };
        },
        else => {
            var sub_pairs: std.ArrayListUnmanaged(bson.Pair) = .empty;
            defer sub_pairs.deinit(arena);
            try set_path(arena, &sub_pairs, segs[1..], value, path, diag);
            pairs.items[idx].value = .{ .doc = try sub_pairs.toOwnedSlice(arena) };
        },
    }
}

fn unset_path(
    arena: std.mem.Allocator,
    pairs: *std.ArrayListUnmanaged(bson.Pair),
    segs: []const []const u8,
) void {
    if (segs.len == 1) {
        if (find_pair(pairs.items, segs[0])) |idx| {
            _ = pairs.orderedRemove(idx);
        }
        return;
    }
    const idx = find_pair(pairs.items, segs[0]) orelse return;
    switch (pairs.items[idx].value) {
        .doc => |sub| {
            var sub_pairs = copy_to_list(bson.Pair, arena, sub) catch return;
            unset_path(arena, &sub_pairs, segs[1..]);
            pairs.items[idx].value = .{ .doc = sub_pairs.items };
        },
        else => {},
    }
}

fn pull_matches(arena: std.mem.Allocator, condition: bson.Value, elem: bson.Value) bool {
    switch (condition) {
        .doc => |cond_pairs| {
            const elem_doc = switch (elem) {
                .doc => |pairs| pairs,
                else => return false,
            };
            if (query.all_operator_keys(cond_pairs)) {
                // Operator condition against the element's value at each
                // operator's field — treat element doc as the doc.
                var ok = true;
                for (cond_pairs) |p| {
                    const actuals = bson.get_pair(elem_doc, p.key[1..]);
                    const a: bson.Value = actuals orelse .null;
                    if (!(query.value_matches_operator(arena, p.key, p.value, a) catch false)) ok = false;
                }
                return ok;
            }
            return (query.matches(arena, &.{ .arena = undefined, .pairs = cond_pairs }, &.{ .arena = undefined, .pairs = elem_doc }) catch false);
        },
        else => return bson.compare(condition, elem) == .eq,
    }
}

fn numeric_add(a: bson.Value, b: bson.Value) UpdateError!bson.Value {
    if (a == .double or b == .double) {
        const sum: f64 = @floatCast(a.as_f128() + b.as_f128());
        return .{ .double = sum };
    }
    if (a == .int64 or b == .int64) {
        const av: i64 = switch (a) {
            .int32 => |i| i,
            .int64 => |i| i,
            else => unreachable,
        };
        const bv: i64 = switch (b) {
            .int32 => |i| i,
            .int64 => |i| i,
            else => unreachable,
        };
        const sum = std.math.add(i64, av, bv) catch return error.InvalidUpdate;
        return .{ .int64 = sum };
    }
    const sum: i64 = @as(i64, a.int32) + b.int32;
    if (sum >= std.math.minInt(i32) and sum <= std.math.maxInt(i32)) {
        return .{ .int32 = @intCast(sum) };
    }
    return .{ .int64 = sum };
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const testing = std.testing;

fn doc_of(pairs: []const bson.Pair) bson.Document {
    return .{ .arena = undefined, .pairs = pairs };
}

test "$set, $inc, $unset, $rename" {
    var doc = bson.Document{ .arena = std.heap.ArenaAllocator.init(testing.allocator), .pairs = &.{} };
    defer doc.arena.deinit();
    doc.pairs = try doc.arena.allocator().dupe(bson.Pair, &.{
        .{ .key = "a", .value = .{ .int32 = 1 } },
        .{ .key = "user", .value = .{ .doc = &.{
            .{ .key = "name", .value = .{ .string = "bob" } },
            .{ .key = "age", .value = .{ .int32 = 30 } },
        } } },
        .{ .key = "gone", .value = .{ .int32 = 9 } },
    });

    try apply(&doc, &doc_of(&.{
        .{ .key = "$set", .value = .{ .doc = &.{
            .{ .key = "user.name", .value = .{ .string = "alice" } },
            .{ .key = "user.city", .value = .{ .string = "NYC" } },
            .{ .key = "new", .value = .{ .int32 = 5 } },
        } } },
        .{ .key = "$inc", .value = .{ .doc = &.{.{ .key = "user.age", .value = .{ .int32 = 2 } }} } },
        .{ .key = "$unset", .value = .{ .doc = &.{.{ .key = "gone", .value = .{ .string = "" } }} } },
        .{ .key = "$rename", .value = .{ .doc = &.{.{ .key = "new", .value = .{ .string = "renamed" } }} } },
    }), null);

    const user = bson.get_pair(doc.pairs, "user").?;
    try testing.expectEqualStrings("alice", user.doc[0].value.string);
    try testing.expectEqual(@as(i64, 32), bson.get_pair(user.doc, "age").?.int32);
    try testing.expectEqualStrings("NYC", bson.get_pair(user.doc, "city").?.string);
    try testing.expect(bson.get_pair(doc.pairs, "gone") == null);
    try testing.expect(bson.get_pair(doc.pairs, "new") == null);
    try testing.expectEqual(@as(i64, 5), bson.get_pair(doc.pairs, "renamed").?.int32);
}

test "$push and $pull" {
    var doc = bson.Document{ .arena = std.heap.ArenaAllocator.init(testing.allocator), .pairs = &.{} };
    defer doc.arena.deinit();
    doc.pairs = try doc.arena.allocator().dupe(bson.Pair, &.{
        .{ .key = "tags", .value = .{ .array = &.{ .{ .string = "a" }, .{ .string = "b" } } } },
    });

    try apply(&doc, &doc_of(&.{
        .{ .key = "$push", .value = .{ .doc = &.{.{ .key = "tags", .value = .{ .string = "c" } }} } },
    }), null);
    try testing.expectEqual(@as(usize, 3), bson.get_pair(doc.pairs, "tags").?.array.len);
    try testing.expectEqualStrings("c", bson.get_pair(doc.pairs, "tags").?.array[2].string);

    try apply(&doc, &doc_of(&.{
        .{ .key = "$pull", .value = .{ .doc = &.{.{ .key = "tags", .value = .{ .string = "b" } }} } },
    }), null);
    const tags = bson.get_pair(doc.pairs, "tags").?.array;
    try testing.expectEqual(@as(usize, 2), tags.len);
    try testing.expectEqualStrings("a", tags[0].string);
    try testing.expectEqualStrings("c", tags[1].string);

    try apply(&doc, &doc_of(&.{
        .{ .key = "$push", .value = .{ .doc = &.{.{ .key = "tags", .value = .{ .doc = &.{.{ .key = "$each", .value = .{ .array = &.{ .{ .string = "x" }, .{ .string = "y" } } } }} } }} } },
    }), null);
    try testing.expectEqual(@as(usize, 4), bson.get_pair(doc.pairs, "tags").?.array.len);
}

test "$set nested creation and _id protection" {
    var doc = bson.Document{ .arena = std.heap.ArenaAllocator.init(testing.allocator), .pairs = &.{} };
    defer doc.arena.deinit();
    doc.pairs = try doc.arena.allocator().dupe(bson.Pair, &.{
        .{ .key = "_id", .value = .{ .int32 = 1 } },
    });

    try apply(&doc, &doc_of(&.{
        .{ .key = "$set", .value = .{ .doc = &.{
            .{ .key = "a.b.c", .value = .{ .int32 = 42 } },
            .{ .key = "arr.1", .value = .{ .string = "x" } },
        } } },
    }), null);
    const a = bson.get_pair(doc.pairs, "a").?;
    const b = bson.get_pair(a.doc, "b").?;
    try testing.expectEqual(@as(i64, 42), bson.get_pair(b.doc, "c").?.int32);
    const arr = bson.get_pair(doc.pairs, "arr").?.array;
    try testing.expectEqual(@as(usize, 2), arr.len);
    try testing.expectEqualStrings("x", arr[1].string);

    try testing.expectError(error.ImmutableId, apply(&doc, &doc_of(&.{
        .{ .key = "$set", .value = .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 2 } }} } },
    }), null));
}

test "a replacement keeps _id and drops every other field" {
    // Mutation check: seed `apply_replacement`'s list from `doc.pairs` (as the
    // operator path does) instead of starting empty. Red -- `gone` survives, and
    // a replacement that does not remove fields is not a replacement.
    var doc = bson.Document{ .arena = std.heap.ArenaAllocator.init(testing.allocator), .pairs = &.{} };
    defer doc.arena.deinit();
    doc.pairs = try doc.arena.allocator().dupe(bson.Pair, &.{
        .{ .key = "_id", .value = .{ .int32 = 7 } },
        .{ .key = "gone", .value = .{ .int32 = 1 } },
        .{ .key = "also_gone", .value = .{ .string = "x" } },
    });

    try apply(&doc, &doc_of(&.{
        .{ .key = "fresh", .value = .{ .int32 = 42 } },
    }), null);

    try testing.expectEqual(@as(usize, 2), doc.pairs.len);
    // _id survives, and stays at the front where it is stored.
    try testing.expectEqualStrings("_id", doc.pairs[0].key);
    try testing.expectEqual(@as(i64, 7), doc.pairs[0].value.int32);
    try testing.expectEqual(@as(i64, 42), bson.get_pair(doc.pairs, "fresh").?.int32);
    try testing.expect(bson.get_pair(doc.pairs, "gone") == null);
    try testing.expect(bson.get_pair(doc.pairs, "also_gone") == null);
}

test "an empty replacement leaves a document holding only its _id" {
    var doc = bson.Document{ .arena = std.heap.ArenaAllocator.init(testing.allocator), .pairs = &.{} };
    defer doc.arena.deinit();
    doc.pairs = try doc.arena.allocator().dupe(bson.Pair, &.{
        .{ .key = "_id", .value = .{ .int32 = 7 } },
        .{ .key = "a", .value = .{ .int32 = 1 } },
    });

    // Legal, and the reason `is_replacement` treats an empty document as one
    // rather than as a no-op set of operators.
    try apply(&doc, &doc_of(&.{}), null);
    try testing.expectEqual(@as(usize, 1), doc.pairs.len);
    try testing.expectEqualStrings("_id", doc.pairs[0].key);
}

test "a replacement may repeat the _id it is replacing, but not change it" {
    // Mutation check: drop the `bson.compare` in `apply_replacement`. Red on the
    // second half -- a replacement would silently rewrite a document's identity,
    // and since the `_id_` index is keyed on it, the stored entry and the stored
    // document would disagree.
    var doc = bson.Document{ .arena = std.heap.ArenaAllocator.init(testing.allocator), .pairs = &.{} };
    defer doc.arena.deinit();
    const original = [_]bson.Pair{
        .{ .key = "_id", .value = .{ .int32 = 7 } },
        .{ .key = "a", .value = .{ .int32 = 1 } },
    };
    doc.pairs = try doc.arena.allocator().dupe(bson.Pair, &original);

    // The same _id, restated: accepted.
    try apply(&doc, &doc_of(&.{
        .{ .key = "_id", .value = .{ .int32 = 7 } },
        .{ .key = "b", .value = .{ .int32 = 2 } },
    }), null);
    try testing.expectEqual(@as(i64, 7), doc.pairs[0].value.int32);
    try testing.expectEqual(@as(i64, 2), bson.get_pair(doc.pairs, "b").?.int32);
    // And only once, not twice.
    try testing.expectEqual(@as(usize, 2), doc.pairs.len);

    // A different _id: refused.
    try testing.expectError(error.ImmutableId, apply(&doc, &doc_of(&.{
        .{ .key = "_id", .value = .{ .int32 = 8 } },
    }), null));

    // Equal across numeric types is the same _id, matching the canonical key
    // encoding the _id_ index descends on.
    try apply(&doc, &doc_of(&.{
        .{ .key = "_id", .value = .{ .double = 7.0 } },
        .{ .key = "c", .value = .{ .int32 = 3 } },
    }), null);
    try testing.expectEqual(@as(i64, 3), bson.get_pair(doc.pairs, "c").?.int32);
}

test "a replacement supplies the _id when the document has none" {
    // The upsert path: the caller seeds a document from the filter's equalities
    // and the replacement carries the _id.
    //
    // Mutation check: make the `old_id == null` arm `continue` without adding the
    // pair. Red -- the upserted document loses the _id the client asked for and
    // gets a generated ObjectId instead, so a retried upsert inserts twice.
    var doc = bson.Document{ .arena = std.heap.ArenaAllocator.init(testing.allocator), .pairs = &.{} };
    defer doc.arena.deinit();

    try apply(&doc, &doc_of(&.{
        .{ .key = "a", .value = .{ .int32 = 1 } },
        .{ .key = "_id", .value = .{ .int32 = 99 } },
    }), null);

    try testing.expectEqual(@as(usize, 2), doc.pairs.len);
    try testing.expectEqualStrings("_id", doc.pairs[0].key);
    try testing.expectEqual(@as(i64, 99), doc.pairs[0].value.int32);
}

test "a mixed update document is refused from either side" {
    // Mutation check: drop the `is_operator_key` guard in `apply`'s operator loop
    // (first case) or in `apply_replacement`'s loop (second). Each leaves one
    // half green and the other red.
    var doc = bson.Document{ .arena = std.heap.ArenaAllocator.init(testing.allocator), .pairs = &.{} };
    defer doc.arena.deinit();

    // Starts with an operator, so operators are expected throughout.
    try testing.expectError(error.InvalidUpdate, apply(&doc, &doc_of(&.{
        .{ .key = "$set", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} } },
        .{ .key = "plain", .value = .{ .int32 = 1 } },
    }), null));

    // Starts with data, so it is a replacement and an operator has no meaning.
    try testing.expectError(error.InvalidUpdate, apply(&doc, &doc_of(&.{
        .{ .key = "plain", .value = .{ .int32 = 1 } },
        .{ .key = "$set", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} } },
    }), null));
}

test "is_replacement decides on the first field only" {
    try testing.expect(is_replacement(&.{}));
    try testing.expect(is_replacement(&.{.{ .key = "a", .value = .{ .int32 = 1 } }}));
    try testing.expect(!is_replacement(&.{.{ .key = "$set", .value = .{ .doc = &.{} } }}));
    // An empty key cannot be an operator, so it reads as data -- and the
    // replacement path then stores it, which is what MongoDB does with it.
    try testing.expect(is_replacement(&.{.{ .key = "", .value = .{ .int32 = 1 } }}));
}

/// A document with one array field, rebuilt per case so a refusal can be
/// checked against untouched bytes.
fn array_doc(arena: std.mem.Allocator) !bson.Document {
    var doc = bson.Document{ .arena = std.heap.ArenaAllocator.init(arena), .pairs = &.{} };
    doc.pairs = try doc.arena.allocator().dupe(bson.Pair, &.{
        .{ .key = "y", .value = .{ .array = &.{
            .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 3 } }} },
            .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 1 } }} },
        } } },
    });
    return doc;
}

fn expect_y_untouched(doc: *const bson.Document) !void {
    const y = doc.get("y") orelse return error.TestUnexpectedResult;
    // The array is still an array. Before this refusal existed it was a
    // document keyed by the path segment's literal text, and everything in it
    // was gone.
    try testing.expect(y == .array);
    try testing.expectEqual(@as(usize, 2), y.array.len);
    try testing.expectEqual(@as(i32, 3), y.array[0].doc[0].value.int32);
    try testing.expectEqual(@as(i32, 1), y.array[1].doc[0].value.int32);
}

test "a positional path is refused and the array survives" {
    // The load-bearing test of the refusal. Each of these used to answer
    // success having replaced `y` with `{"<segment>": ...}` -- the array and
    // both its elements discarded, `ok: 1`, `modifiedCount: 1`.
    //
    // Mutation check: delete the `reject_positional` call in `apply` and every
    // case here goes red on `expect_y_untouched`, not on the error.
    const cases = [_][]const u8{
        "y.$[i].b", // filtered positional
        "y.$[].b", // all-positional
        "y.$.b", // positional
        "y.$[i]", // as the leaf
        "$", // in first position
        "y.$[i].c.$[j].d", // nested, two identifiers
    };
    for (cases) |path| {
        var doc = try array_doc(testing.allocator);
        defer doc.arena.deinit();
        var diag: Diagnostic = .{};
        try testing.expectError(error.PositionalUnsupported, apply(&doc, &doc_of(&.{
            .{ .key = "$set", .value = .{ .doc = &.{.{ .key = path, .value = .{ .int32 = 2 } }} } },
        }), &diag));
        try testing.expectEqualStrings(path, diag.path);
        try expect_y_untouched(&doc);
    }
}

test "every operator refuses a positional path, not just $set" {
    // The destruction was below the operator, in the shared path walk: `$inc`
    // through `$[i]` stored its operand instead of incrementing. So the
    // refusal has to be below the operator too.
    const ops = [_]struct { op: []const u8, value: bson.Value }{
        .{ .op = "$set", .value = .{ .int32 = 2 } },
        .{ .op = "$inc", .value = .{ .int32 = 10 } },
        .{ .op = "$unset", .value = .{ .string = "" } },
        .{ .op = "$push", .value = .{ .int32 = 1 } },
        .{ .op = "$pull", .value = .{ .int32 = 1 } },
    };
    for (ops) |o| {
        var doc = try array_doc(testing.allocator);
        defer doc.arena.deinit();
        try testing.expectError(error.PositionalUnsupported, apply(&doc, &doc_of(&.{
            .{ .key = o.op, .value = .{ .doc = &.{.{ .key = "y.$[i].b", .value = o.value }} } },
        }), null));
        try expect_y_untouched(&doc);
    }
}

test "$rename checks its destination, which is the value not the key" {
    var doc = try array_doc(testing.allocator);
    defer doc.arena.deinit();
    var diag: Diagnostic = .{};
    try testing.expectError(error.PositionalUnsupported, apply(&doc, &doc_of(&.{
        .{ .key = "$rename", .value = .{ .doc = &.{
            .{ .key = "y", .value = .{ .string = "z.$[i]" } },
        } } },
    }), &diag));
    try testing.expectEqualStrings("z.$[i]", diag.path);
    try expect_y_untouched(&doc);
}

test "nothing in the update is applied when one of its paths is refused" {
    // The refusal is taken before the first write, so the good path in this
    // update does not land either. Mutation check: move `reject_positional`
    // inside the operator loop and `ok` appears on the document.
    var doc = try array_doc(testing.allocator);
    defer doc.arena.deinit();
    try testing.expectError(error.PositionalUnsupported, apply(&doc, &doc_of(&.{
        .{ .key = "$set", .value = .{ .doc = &.{
            .{ .key = "ok", .value = .{ .int32 = 1 } },
            .{ .key = "y.$[i].b", .value = .{ .int32 = 2 } },
        } } },
    }), null));
    try testing.expect(doc.get("ok") == null);
    try expect_y_untouched(&doc);
}

test "a non-numeric segment under an array is PathNotViable, not a new field" {
    // The rest of the class the positional forms belonged to. `y.nope.b` is
    // not a positional operator and is refused for a different reason with a
    // different code -- measured on mongod 8.3.7, which answers 28 here and 2
    // for the positional forms.
    const cases = [_][]const u8{ "y.nope.b", "y.nope", "y.$x.b" };
    for (cases) |path| {
        var doc = try array_doc(testing.allocator);
        defer doc.arena.deinit();
        var diag: Diagnostic = .{};
        try testing.expectError(error.PathNotViable, apply(&doc, &doc_of(&.{
            .{ .key = "$set", .value = .{ .doc = &.{.{ .key = path, .value = .{ .int32 = 2 } }} } },
        }), &diag));
        try expect_y_untouched(&doc);
    }
}

test "a numeric segment still addresses an array element" {
    // The regression guard for the refusal above: indexed paths are the one
    // way into an array that does work, and they must keep working, including
    // the null padding past the end.
    var doc = try array_doc(testing.allocator);
    defer doc.arena.deinit();
    try apply(&doc, &doc_of(&.{
        .{ .key = "$set", .value = .{ .doc = &.{
            .{ .key = "y.0.b", .value = .{ .int32 = 7 } },
            .{ .key = "y.3.b", .value = .{ .int32 = 8 } },
        } } },
    }), null);
    const y = doc.get("y").?;
    try testing.expectEqual(@as(usize, 4), y.array.len);
    try testing.expectEqual(@as(i32, 7), y.array[0].doc[0].value.int32);
    try testing.expect(y.array[2] == .null);
    try testing.expectEqual(@as(i32, 8), y.array[3].doc[0].value.int32);
}

test "a replacement is not a path, so it is not refused" {
    // The one case out of seventeen where this server already agreed with
    // mongod: `arrayFilters` alongside a replacement is ignored by both, and
    // a replacement field named like a path is data, not a path.
    var doc = try array_doc(testing.allocator);
    defer doc.arena.deinit();
    try apply(&doc, &doc_of(&.{
        .{ .key = "z", .value = .{ .int32 = 1 } },
    }), null);
    try testing.expect(doc.get("y") == null);
    try testing.expectEqual(@as(i32, 1), doc.get("z").?.int32);
}
