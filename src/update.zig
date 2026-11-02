//! Update operators: $set, $unset, $inc, $push, $pull, $rename with
//! dot-path navigation, including MongoDB's three positional forms.
//! Mutates the document's pairs in place, allocating from the document's
//! own arena.
//!
//! A path with a positional segment names a *set* of concrete paths rather
//! than one: `y.$[].b` on a two-element array names `y.0.b` and `y.1.b`.
//! `resolve` turns the former into the latter against the document at hand,
//! and every operator then walks the concrete paths it already knew how to
//! walk. Nothing below `resolve` knows a positional segment exists.

const std = @import("std");
const bson = @import("bson.zig");
const query = @import("query.zig");
const assert = @import("assert.zig").assert;

pub const UpdateError = error{
    ImmutableId,
    InvalidUpdate,
    /// `$inc` or `$mul` against a stored field that is not a number, and by an
    /// operand that is not one. Both are mongod's `TypeMismatch` (14) rather
    /// than the `BadValue` most bad updates answer, and each has its own
    /// sentence, so they are two errors.
    NotNumericField,
    NotNumericOperand,
    /// `$addToSet` or `$pullAll` against a field that is not an array.
    /// `BadValue` (2) on mongod, where `$pop` against one is `TypeMismatch`.
    NotAnArrayField,
    /// `$pop` against a field that is not an array. Same mistake as
    /// `NotAnArrayField`, different code -- measured, not derived.
    NotAnArrayPathElement,
    /// `$pop` by anything that is not 1 or -1. `FailedToParse` (9).
    BadPopArgument,
    /// `$pullAll` by something that is not an array of values.
    PullAllNeedsArray,
    /// `$pull` handed a condition the query engine refuses. The condition is a
    /// query, so it is judged by the query engine's rules and reported with
    /// its vocabulary -- `opts.filter_diag` carries which.
    BadPullCondition,
    /// `$each` that is not an array.
    BadEach,
    /// More distinct paths in one update than the conflict check can hold. A
    /// refusal rather than an unchecked update: see `max_written_paths`.
    TooManyUpdatePaths,
    /// `$bit`'s four refusals. All of them are `BadValue` (2) on mongod and each
    /// has its own sentence, which is why they are four errors and not one.
    BitNeedsDocument,
    BitUnknownOperator,
    BitOperandNotIntegral,
    BitOnNonIntegral,
    /// A name that is not in the operator table. mongod's `FailedToParse` (9),
    /// and a refusal rather than a silent skip.
    UnknownModifier,
    /// A known operator whose argument is not a document of fields.
    ModifierNeedsFields,
    /// Two paths in one update where either is a prefix of the other:
    /// mongod's `ConflictingUpdateOperators` (40).
    ConflictingUpdate,
    /// `$currentDate` handed a document that is not `{$type: date|timestamp}`.
    BadCurrentDateType,
    /// `$currentDate` handed something that is neither a bool nor a document.
    BadCurrentDateOperand,
    /// A `$push` modifier that is unknown, or whose operand is not what it
    /// takes: `$slice` and `$position` want a number.
    BadPushModifier,
    /// `$push`'s `$sort` handed something that is neither a number nor a
    /// document. mongod has six sentences for a bad `$sort` and they are six
    /// errors here, because each names a different mistake and a client
    /// reading one of them is being told which.
    BadPushSortOperand,
    /// `$sort: <n>` where `n` is not exactly 1 or -1. `2` is refused, where a
    /// *key pattern* would take it as a direction -- measured, and the two
    /// rules genuinely differ.
    BadPushSortWhole,
    /// `$sort: {}`. A sort pattern names fields; an empty one names none.
    EmptySortPattern,
    /// `$sort: {"": 1}`.
    EmptySortField,
    /// `$sort: {"p..q": 1}` or `{"p.": 1}` -- a dotted field with an empty
    /// part. Distinct from `EmptySortField`: mongod names the offending field.
    DottedSortFieldEmptyPart,
    /// `$sort: {a: <n>}` where `n` is not exactly 1 or -1.
    BadSortElementValue,
    /// A path segment that is not a field to create: a non-numeric name
    /// applied to an array, or any name applied to a scalar element a
    /// positional segment selected. mongod's `PathNotViable`.
    PathNotViable,
    /// `$`, `$[]` or `$[<identifier>]` as a path's first segment, where there
    /// is no array above it to descend into.
    PositionalFirst,
    /// More than one `$` in one path. Only the first can be resolved: the
    /// query records one matched element per document, not one per level.
    TooManyPositional,
    /// `$[<identifier>]` naming an identifier that no array filter binds.
    NoArrayFilter,
    /// An array filter whose top-level field name is not `[a-z][a-zA-Z0-9]*`.
    BadArrayFilterIdentifier,
    /// An array filter whose identifier no path in the update mentions. A
    /// filter that selects nothing is a typo, so mongod refuses rather than
    /// quietly ignoring it -- and so a `$[i]` misspelt on one side or the
    /// other is caught by whichever half it broke.
    UnusedArrayFilter,
    /// Two array filters binding the same identifier.
    DuplicateArrayFilter,
    /// An array filter with no top-level field name to bind.
    EmptyArrayFilter,
    /// An array filter whose top-level fields name two different identifiers.
    MultipleArrayFilterIdentifiers,
    /// A `$`-prefixed name at the top of an array filter that is no operator
    /// at all. mongod's sentence names it and suggests `$getField`; `$not` has
    /// a sentence of its own pointing at `$nor`.
    UnknownArrayFilterOperator,
    /// `$expr`, `$where` or `$text` in an array filter: real operators, refused
    /// *here*. `$expr` answers 224 where the other two answer 2 -- measured,
    /// and the reason the name travels with the error.
    ArrayFilterOperatorNotAllowed,
    /// `$and`/`$or`/`$nor` in an array filter handed something that is not an
    /// array, an empty one, or an array holding a non-document. Three
    /// sentences, one per mistake, each naming the operator.
    ArrayFilterOperandNotArray,
    ArrayFilterOperandEmpty,
    ArrayFilterBranchNotDocument,
    /// Logical operators nested deeper than this file walks. mongod has its own
    /// (much larger) depth limit; this is a bound, not a rule copied from it.
    ArrayFilterTooDeep,
    /// A positional segment whose array is absent from the document. Array
    /// updates address what is there; unlike `$set` on a plain path, they do
    /// not bring it into being.
    ArrayPathRequired,
    /// A positional segment whose path names something that is not an array.
    NotAnArrayPath,
    /// `$` where the query holds no predicate on the array, or none that any
    /// element satisfies. `$` writes *the element the query matched*, so with
    /// no such predicate there is nothing for it to mean.
    NoPositionalMatch,
    /// `$rename` with a positional source or destination. Both ends of a
    /// rename are refused by mongod: a rename moves a field, and a positional
    /// path names an element rather than a field.
    RenameDynamicSource,
    RenameDynamicDestination,
    /// `$rename` whose destination is not a field name at all. Measured:
    /// mongod refuses it before the scan, where this server accepted it and
    /// renamed nothing.
    RenameDestinationNotString,
    OutOfMemory,
    /// A `$pull` condition's regex ran past `query.regex_step_limit`.
    RegexTooComplex,
};

/// What a refusal was about, so the reply can name it instead of saying "bad
/// update". Mostly borrowed from the update document, which outlives the call;
/// `ArrayPathRequired` and `NotAnArrayPath` name a *resolved* prefix
/// (`y.1.c`), which is allocated from the same arena as the document copy.
pub const Diagnostic = struct {
    path: []const u8 = "",
    segment: []const u8 = "",
    /// A second name, for the one message that mentions two.
    other: []const u8 = "",
    /// The element a path could not be created inside, for the one sentence
    /// mongod renders a *value* into: "Cannot create field 'b' in element
    /// {a: 7}". Borrowed from the document being updated, which outlives the
    /// reply this is rendered into -- the update fails, the handler returns, and
    /// `update_refusal` runs before anything the tree owns is released.
    element: ?bson.Pair = null,
};

fn note(diag: ?*Diagnostic, path: []const u8, segment: []const u8) void {
    if (diag) |d| d.* = .{ .path = path, .segment = segment };
}

/// One `arrayFilters` entry: the identifier `$[<identifier>]` spells, and the
/// predicate that decides which elements it selects.
///
/// `used` is written by `validate` as it walks the update's paths, and read
/// once afterwards -- which is the whole of `UnusedArrayFilter`.
pub const ArrayFilter = struct {
    /// Filled in by `validate` from `pairs`, not by the caller.
    ident: []const u8 = "",
    /// The predicate, with `ident` still on the front of every key.
    pairs: []const bson.Pair,
    used: bool = false,
};

pub const Options = struct {
    /// Bound to the `$[<identifier>]` segments of the update's paths.
    array_filters: []ArrayFilter = &.{},
    /// The command's query. `$` resolves against it, so an update carrying one
    /// without this is refused rather than guessing at an element.
    query: ?[]const bson.Pair = null,
    /// Whether this application is building a document an upsert will insert.
    /// `$setOnInsert` is the one operator that asks.
    inserting: bool = false,
    /// The clock `$currentDate` reads, in Unix milliseconds. There is no
    /// fallback to a global one: this file has no `io` to read the real clock
    /// through, and a caller that forgets gets the epoch rather than a value
    /// that changes between runs. The command handlers pass the same clock
    /// `ttl_sweep` and the cursor sweep already use.
    now_ms: i64 = 0,
    diag: ?*Diagnostic = null,
    /// Where a refused `$pull` condition writes what was wrong with it. A
    /// second diagnostic because it is a *filter*'s vocabulary, not an
    /// update's, and `commands.zig` renders it with the same table every other
    /// refused filter goes through.
    filter_diag: ?*query.FilterDiagnostic = null,
};

const max_path_segments = 16;

/// The wrapper field an element is matched under. A predicate written against
/// an element (`{"i.b": 3}`, `{"y.b": 3}`) becomes one written against
/// `{elem_key: <element>}`, which is a document the query engine can answer
/// about without knowing anything about arrays or identifiers.
const elem_key = "e";

/// One segment of a parsed path.
const Segment = union(enum) {
    literal: []const u8,
    /// `$[]` -- every element.
    all,
    /// `$[<identifier>]` -- the elements its array filter selects, by index
    /// into `Options.array_filters`.
    filtered: usize,
    /// `$` -- the one element the query matched.
    first,
};

const Path = struct {
    text: []const u8,
    segs: [max_path_segments]Segment,
    n: usize,

    /// The literal name of segment `i`, or "" when it is a positional form.
    /// Only a refusal reads it, to name the element it could not descend into
    /// the way mongod names it.
    fn key_at(self: *const Path, i: usize) []const u8 {
        if (i >= self.n) return "";
        return switch (self.segs[i]) {
            .literal => |lit| lit,
            else => "",
        };
    }
};

fn is_positional_segment(seg: []const u8) bool {
    if (std.mem.eql(u8, seg, "$")) return true;
    return seg.len >= 3 and std.mem.startsWith(u8, seg, "$[") and seg[seg.len - 1] == ']';
}

fn has_positional(path: []const u8) bool {
    var it = std.mem.splitScalar(u8, path, '.');
    while (it.next()) |seg| if (is_positional_segment(seg)) return true;
    return false;
}

/// mongod's rule for an array filter identifier, measured on 8.3.7: `aB2` is
/// accepted, `Ab`, `a_b` and `1x` are not.
fn valid_identifier(ident: []const u8) bool {
    if (ident.len == 0) return false;
    if (ident[0] < 'a' or ident[0] > 'z') return false;
    for (ident[1..]) |c| if (!std.ascii.isAlphanumeric(c)) return false;
    return true;
}

fn find_filter(filters: []const ArrayFilter, ident: []const u8) ?usize {
    for (filters, 0..) |f, i| if (std.mem.eql(u8, f.ident, ident)) return i;
    return null;
}

/// Split a path into segments, classifying the positional ones and binding
/// each identifier to its array filter.
///
/// This is the static half of a positional update: it depends on the update
/// and the filters, never on a document, so it answers the same way for every
/// document a multi-update touches.
fn parse_path(text: []const u8, opts: Options) UpdateError!Path {
    var p: Path = .{ .text = text, .segs = undefined, .n = 0 };
    var dollars: usize = 0;
    var it = std.mem.splitScalar(u8, text, '.');
    while (it.next()) |seg| {
        if (p.n >= max_path_segments) return error.InvalidUpdate;
        p.segs[p.n] = seg: {
            if (!is_positional_segment(seg)) break :seg .{ .literal = seg };
            if (p.n == 0) {
                note(opts.diag, text, seg);
                return error.PositionalFirst;
            }
            if (std.mem.eql(u8, seg, "$")) {
                dollars += 1;
                break :seg .first;
            }
            const ident = seg[2 .. seg.len - 1];
            if (ident.len == 0) break :seg .all;
            const found = find_filter(opts.array_filters, ident) orelse {
                note(opts.diag, text, ident);
                return error.NoArrayFilter;
            };
            opts.array_filters[found].used = true;
            break :seg .{ .filtered = found };
        };
        p.n += 1;
    }
    if (dollars > 1) {
        note(opts.diag, text, "$");
        return error.TooManyPositional;
    }
    return p;
}

/// Everything about an update that can be refused without reading a document:
/// the array filters, then every path they bind into.
///
/// Called by `apply`, and separately by the command handlers *before* they
/// scan for matches -- an update naming an identifier nothing binds is
/// refused whether or not it would have matched anything, which is also what
/// makes `UnusedArrayFilter` observable on a filter that matches no document.
pub fn validate(update: []const bson.Pair, opts: Options) UpdateError!void {
    // A replacement carries data, not paths, so nothing here applies to it --
    // which is also why mongod ignores `arrayFilters` alongside one, the
    // single case out of seventeen where this server already agreed with it.
    if (is_replacement(update)) return;
    try bind_array_filters(opts);
    var written: WrittenPaths = .{};
    for (update) |op| {
        if (!is_known_operator(op.key)) {
            note(opts.diag, "", op.key);
            return error.UnknownModifier;
        }
        const ops = doc_pairs(op.value) orelse {
            note(opts.diag, "", op.value.type_name());
            return error.ModifierNeedsFields;
        };
        const rename = std.mem.eql(u8, op.key, "$rename");
        const push = std.mem.eql(u8, op.key, "$push");
        const pull = std.mem.eql(u8, op.key, "$pull");
        for (ops) |p| {
            try note_written(&written, p.key, opts);
            // Every operand shape that can be judged without a document is
            // judged here, for the reason `$push`'s modifiers already were:
            // mongod parses the whole update before it looks for a match, so
            // `{$pop: {a: 5}}` against a filter matching nothing is still an
            // error where this server answered ok: 1 with n: 0. Eight shapes,
            // measured; the rules are the ones `apply` enforces when a
            // document *is* matched, which is why they name the same errors.
            try validate_operand(op.key, p, opts);
            // A `$pull` condition is a query, and an unknown operator in one
            // used to remove nothing and answer ok -- the update-side spelling
            // of the same silent wrong answer `find` had.
            if (pull) {
                var fd: query.FilterDiagnostic = .{};
                query.validate_pull_condition(p.value, opts.filter_diag orelse &fd) catch |err| switch (err) {
                    error.OutOfMemory => return error.OutOfMemory,
                    error.BadFilter => return error.BadPullCondition,
                };
            }
            // `$push`'s modifiers are judged here, not where they are applied:
            // mongod parses the whole update document before it looks for a
            // document, so `{$each: [], $sort: {}}` against a filter that
            // matches nothing is still an error. Measured, and the reason a
            // no-match update used to answer ok: 1 to a malformed `$sort`.
            if (push and each_of(p.value) != null) {
                _ = try parse_push_modifiers(p.value.doc, opts, p.key);
            }
            if (rename and p.value == .string) try note_written(&written, p.value.string, opts);
            if (rename) {
                if (has_positional(p.key)) {
                    note(opts.diag, p.key, "");
                    return error.RenameDynamicSource;
                }
                if (p.value == .string and has_positional(p.value.string)) {
                    note(opts.diag, p.value.string, "");
                    return error.RenameDynamicDestination;
                }
                continue;
            }
            _ = try parse_path(p.key, opts);
        }
    }
    for (opts.array_filters) |f| {
        if (f.used) continue;
        note(opts.diag, "", f.ident);
        return error.UnusedArrayFilter;
    }
}

/// The operand shapes an operator refuses whatever document it is handed.
///
/// Deliberately only the document-independent half: `$inc` against a
/// non-numeric *field* needs the document and stays where it is applied, while
/// `$inc` by a non-numeric *operand* is wrong before anything is read. The
/// same split mongod makes.
fn validate_operand(op_name: []const u8, p: bson.Pair, opts: Options) UpdateError!void {
    const Op = enum { pop, pull_all, add_to_set, current_date, inc, mul, rename, other };
    const which: Op = if (std.mem.eql(u8, op_name, "$pop"))
        .pop
    else if (std.mem.eql(u8, op_name, "$pullAll"))
        .pull_all
    else if (std.mem.eql(u8, op_name, "$addToSet"))
        .add_to_set
    else if (std.mem.eql(u8, op_name, "$currentDate"))
        .current_date
    else if (std.mem.eql(u8, op_name, "$inc"))
        .inc
    else if (std.mem.eql(u8, op_name, "$mul"))
        .mul
    else if (std.mem.eql(u8, op_name, "$rename"))
        .rename
    else
        .other;
    switch (which) {
        .other => {},
        .pop => {
            if (!p.value.is_number()) {
                note(opts.diag, p.key, "");
                return error.BadPopArgument;
            }
            const n = p.value.as_f128();
            if (n != 1 and n != -1) {
                note(opts.diag, p.key, "");
                return error.BadPopArgument;
            }
        },
        .pull_all => if (p.value != .array) {
            if (opts.diag) |d| d.* = .{ .path = p.key, .other = p.value.type_name() };
            return error.PullAllNeedsArray;
        },
        .add_to_set => if (each_of(p.value)) |each| {
            if (each != .array) {
                note(opts.diag, p.key, "$addToSet");
                return error.BadEach;
            }
        },
        .current_date => _ = try current_date_kind(p.value, opts, p.key),
        // The operator's own name travels with the refusal: mongod says
        // "increment" for one and "multiply" for the other.
        .inc, .mul => if (!p.value.is_number()) {
            note(opts.diag, p.key, op_name);
            return error.NotNumericOperand;
        },
        .rename => if (p.value != .string) {
            note(opts.diag, p.key, "");
            return error.RenameDestinationNotString;
        },
    }
}

/// The operator table. A name not in it is a typo, and a typo that is quietly
/// ignored is an update the client believes happened -- so an unknown modifier
/// is refused rather than skipped, which is what mongod does and what this
/// server did not.
const known_operators = [_][]const u8{
    "$set", "$setOnInsert", "$unset",  "$inc",         "$mul",
    "$min", "$max",         "$push",   "$pull",        "$addToSet",
    "$pop", "$pullAll",     "$rename", "$currentDate", "$bit",
};

fn is_known_operator(name: []const u8) bool {
    for (known_operators) |k| if (std.mem.eql(u8, name, k)) return true;
    return false;
}

/// How many distinct paths one update may write.
///
/// The bound is what keeps the conflict check on the stack: it is quadratic in
/// the number of paths, which is fine at this size and would not be at an
/// unbounded one. 512 slices is 8 KiB of frame, and 512 fields in one update
/// document is already past anything a driver sends.
///
/// **What changed is the failure at the bound, not the bound's existence.** It
/// was 64 and past it the check simply *stopped*, on the argument that refusing
/// a legal 65-field update is worse than missing a conflict in one. That trades
/// a visible refusal for a silent wrong answer -- `{$set: {a: 1, ...}, $inc:
/// {a: 1}}` with 64 fields in front of it was accepted and applied both
/// operators to `a` -- which is the trade amendment A6 exists to refuse. So the
/// number moved far enough out that no real update meets it, and meeting it is
/// now an error that says so. mongod has no such limit; that divergence is
/// recorded in PLAN §6 and is a refusal rather than a wrong answer.
pub const max_written_paths = 512;

/// Record a path this update writes, refusing a second one that collides.
///
/// Two paths collide when either is a prefix of the other at a segment
/// boundary: `a` and `a` obviously, and `a` and `a.b` because writing the
/// parent decides what the child is. `a.b` and `a.c` are siblings and fine.
/// mongod calls this ConflictingUpdateOperators and it applies across
/// operators and within one: `{$set: {a: 2}, $inc: {a: 1}}` and
/// `{$set: {a: 2, "a.b": 3}}` are both refused.
const WrittenPaths = struct {
    items: [max_written_paths][]const u8 = undefined,
    n: usize = 0,

    fn slice(self: *const WrittenPaths) []const []const u8 {
        return self.items[0..self.n];
    }

    fn append(self: *WrittenPaths, path: []const u8) UpdateError!void {
        // Past the bound the *update* stops, not the check. Silently stopping
        // the check accepts a conflict it can no longer see, and an update that
        // applies two operators to one path is a wrong answer in the data.
        if (self.n == self.items.len) return error.TooManyUpdatePaths;
        self.items[self.n] = path;
        self.n += 1;
    }
};

fn note_written(
    written: *WrittenPaths,
    path: []const u8,
    opts: Options,
) UpdateError!void {
    for (written.slice()) |seen| {
        const common = prefix_of(seen, path) orelse continue;
        if (opts.diag) |d| d.* = .{ .path = path, .segment = common };
        return error.ConflictingUpdate;
    }
    written.append(path) catch |err| {
        note(opts.diag, path, "");
        return err;
    };
}

/// The shorter of two paths when one is a prefix of the other at a segment
/// boundary, else null.
fn prefix_of(a: []const u8, b: []const u8) ?[]const u8 {
    const short = if (a.len <= b.len) a else b;
    const long = if (a.len <= b.len) b else a;
    if (!std.mem.startsWith(u8, long, short)) return null;
    if (long.len != short.len and long[short.len] != '.') return null;
    return short;
}

/// What a name at the top of an array filter is, before anything is bound.
///
/// The whole point of the table is that an array filter is a *query*, and a
/// query's top level may hold operators as well as fields. This file used to
/// read the identifier off top-level names alone, which made every one of
/// these a `BadArrayFilterIdentifier` -- including the three mongod descends
/// into to find the identifier written inside them.
const FilterKey = enum {
    /// A field name. The identifier is the part before its first dot.
    field,
    /// `$and`/`$or`/`$nor`: walked into, and kept in the predicate.
    logical,
    /// `$comment`: carries no identifier and no meaning. mongod ignores it --
    /// measured, beside a field that does bind one -- so it is dropped rather
    /// than handed to a matcher that has never heard of it.
    comment,
    /// A real operator that this context refuses: `$expr`, `$where`, `$text`.
    not_allowed,
    /// Everything else `$`-prefixed.
    unknown,
};

fn classify_filter_key(key: []const u8) FilterKey {
    if (key.len == 0 or key[0] != '$') return .field;
    const logical = [_][]const u8{ "$and", "$or", "$nor" };
    for (logical) |name| if (std.mem.eql(u8, key, name)) return .logical;
    if (std.mem.eql(u8, key, "$comment")) return .comment;
    const not_allowed = [_][]const u8{ "$expr", "$where", "$text" };
    for (not_allowed) |name| if (std.mem.eql(u8, key, name)) return .not_allowed;
    return .unknown;
}

/// How deep `$and`/`$or`/`$nor` may nest in one array filter. mongod's own
/// limit is far larger; this is a bound so the walk below cannot recurse on
/// client input without one, and no filter anybody writes comes near it.
const max_filter_depth = 16;

/// Read each array filter's identifier off the field names it holds, at the
/// top level or inside a logical operator.
///
/// `{"i.b": 3}` binds `i`; `{"i.b": 3, "i.c": 1}` also binds `i` and is legal;
/// `{"i.b": 3, "j.b": 1}` names two and is not. Measured, all four -- and
/// measured again for the operators: `{$or: [{"i.b": 3}]}` binds `i` from
/// inside the branch, and `{$or: [{"i.b": 3}, {"j.b": 7}]}` is the same
/// two-identifier refusal a flat one would be.
fn bind_array_filters(opts: Options) UpdateError!void {
    for (opts.array_filters) |*f| {
        var ident: ?[]const u8 = null;
        try scan_filter_idents(f.pairs, opts, &ident, 0);
        const name = ident orelse return error.EmptyArrayFilter;
        if (!valid_identifier(name)) {
            note(opts.diag, "", name);
            return error.BadArrayFilterIdentifier;
        }
        f.ident = name;
    }
    for (opts.array_filters, 0..) |f, i| {
        for (opts.array_filters[i + 1 ..]) |g| {
            if (!std.mem.eql(u8, f.ident, g.ident)) continue;
            note(opts.diag, "", f.ident);
            return error.DuplicateArrayFilter;
        }
    }
}

/// One level of the identifier walk: field names bind, logical operators are
/// descended into, everything else is refused with the sentence mongod uses.
///
/// Recursive, bounded by `max_filter_depth`. The file's other tree walks are
/// iterative; this one follows `query.zig`, which recurses through the same
/// three operators when it evaluates them, and the bound is what a recursion
/// on client input owes.
fn scan_filter_idents(
    pairs: []const bson.Pair,
    opts: Options,
    ident: *?[]const u8,
    depth: usize,
) UpdateError!void {
    if (depth >= max_filter_depth) return error.ArrayFilterTooDeep;
    for (pairs) |p| switch (classify_filter_key(p.key)) {
        .comment => continue,
        .not_allowed => {
            note(opts.diag, "", p.key);
            return error.ArrayFilterOperatorNotAllowed;
        },
        .unknown => {
            note(opts.diag, "", p.key);
            return error.UnknownArrayFilterOperator;
        },
        .logical => {
            for (try filter_branches(p, opts)) |branch| {
                try scan_filter_idents(branch.doc, opts, ident, depth + 1);
            }
        },
        .field => {
            const name = p.key[0 .. std.mem.indexOfScalar(u8, p.key, '.') orelse p.key.len];
            if (ident.*) |first| {
                if (std.mem.eql(u8, first, name)) continue;
                if (opts.diag) |d| d.* = .{ .segment = first, .other = name };
                return error.MultipleArrayFilterIdentifiers;
            }
            ident.* = name;
        },
    };
}

/// A logical operator's branches, with the three shapes mongod refuses refused.
/// Every element is known to be a `.doc` on return, which is what lets
/// `rewrite_filter` walk the same tree without re-checking it.
fn filter_branches(p: bson.Pair, opts: Options) UpdateError![]const bson.Value {
    const branches = switch (p.value) {
        .array => |a| a,
        else => {
            note(opts.diag, "", p.key);
            return error.ArrayFilterOperandNotArray;
        },
    };
    if (branches.len == 0) {
        note(opts.diag, "", p.key);
        return error.ArrayFilterOperandEmpty;
    }
    for (branches) |b| if (b != .doc) {
        note(opts.diag, "", p.key);
        return error.ArrayFilterBranchNotDocument;
    };
    return branches;
}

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
    opts: Options,
) UpdateError!void {
    if (is_replacement(update.pairs)) return apply_replacement(doc, update.pairs);
    // Up front rather than at the point of use, because one update names
    // several paths: validating as we walk would refuse the third path having
    // already rewritten what the first two named.
    try validate(update.pairs, opts);
    const arena = doc.arena.allocator();
    var pairs = try copy_to_list(bson.Pair, arena, doc.pairs);
    for (update.pairs) |op| {
        // The first field decided this is an operator update, so a field that
        // is not one is a mixed document -- which MongoDB rejects rather than
        // guessing at.
        if (!is_operator_key(op.key)) return error.InvalidUpdate;
        try apply_operator(arena, &pairs, op.key, op.value, opts);
    }
    doc.pairs = try pairs.toOwnedSlice(arena);
}

/// The concrete paths one update path names in `root`.
///
/// A path with no positional segment names itself, and is returned unresolved
/// -- including when nothing along it exists, because `$set` on a plain path
/// creates what it needs. A positional segment is different: it addresses
/// elements that are already there, so an absent or non-array path is a
/// refusal rather than a creation.
fn resolve(
    arena: std.mem.Allocator,
    root: []const bson.Pair,
    text: []const u8,
    opts: Options,
) UpdateError![]const []const []const u8 {
    const path = try parse_path(text, opts);
    var out: std.ArrayListUnmanaged([]const []const u8) = .empty;
    var walk = Walk{ .arena = arena, .opts = opts, .path = &path, .out = &out };
    try walk.descend(.{ .doc = root }, 0);
    return out.items;
}

/// Expands one parsed path into the concrete paths it names, depth first, so
/// the results come out in document order.
const Walk = struct {
    arena: std.mem.Allocator,
    opts: Options,
    path: *const Path,
    out: *std.ArrayListUnmanaged([]const []const u8),
    /// The concrete segments chosen so far. Positional ones hold the index
    /// they resolved to, which is what makes `y.1.c` the prefix a refusal
    /// names.
    buf: [max_path_segments][]const u8 = undefined,

    fn descend(self: *Walk, container: ?bson.Value, i: usize) UpdateError!void {
        if (i == self.path.n) {
            try self.out.append(self.arena, try self.arena.dupe([]const u8, self.buf[0..i]));
            return;
        }
        switch (self.path.segs[i]) {
            .literal => |lit| {
                self.buf[i] = lit;
                try self.descend(child_value(container, lit), i + 1);
            },
            else => try self.spread(container, i),
        }
    }

    /// A positional segment: one step down, several ways.
    fn spread(self: *Walk, container: ?bson.Value, i: usize) UpdateError!void {
        const value = container orelse {
            note(self.opts.diag, try self.prefix_text(i), "");
            return error.ArrayPathRequired;
        };
        const arr = switch (value) {
            .array => |a| a,
            else => {
                note(self.opts.diag, try self.prefix_text(i), "");
                return error.NotAnArrayPath;
            },
        };
        switch (self.path.segs[i]) {
            .all => for (arr, 0..) |elem, k| try self.element(elem, k, i),
            .filtered => |fi| {
                const f = self.opts.array_filters[fi];
                const pred = try rewrite_filter(self.arena, f.pairs, f.ident.len, 0);
                for (arr, 0..) |elem, k| {
                    if (matches_element(self.arena, .{ .wrapped = pred }, elem)) {
                        try self.element(elem, k, i);
                    }
                }
            },
            .first => {
                const k = try self.first_match(arr, i);
                try self.element(arr[k], k, i);
            },
            .literal => unreachable,
        }
    }

    fn element(self: *Walk, elem: bson.Value, k: usize, i: usize) UpdateError!void {
        // A scalar element with more path below it is not a field to create.
        // Without this the walk would hand `y.1.b` to `set_path`, which would
        // replace the `7` at `y.1` with `{b: 9}` -- the same class of silent
        // destruction the positional forms themselves used to cause.
        if (i + 1 < self.path.n) switch (self.path.segs[i + 1]) {
            .literal => |lit| switch (elem) {
                .doc, .array => {},
                else => {
                    refuse_path(self.opts.diag, self.path.text, lit, self.path.key_at(i), elem);
                    return error.PathNotViable;
                },
            },
            else => {},
        };
        self.buf[i] = try std.fmt.allocPrint(self.arena, "{d}", .{k});
        try self.descend(elem, i + 1);
    }

    /// The resolved path above segment `i`: `y`, or `y.1.c` under a positional
    /// segment that already chose an element. This is the path a refusal
    /// names, and mongod names the same one.
    fn prefix_text(self: *Walk, i: usize) UpdateError![]const u8 {
        return std.mem.join(self.arena, ".", self.buf[0..i]);
    }

    /// Which element the query matched, for `$`.
    ///
    /// The query is written against the *unresolved* path -- `{"y.b": 3}`
    /// selects an element of `y` however deep a positional segment above it
    /// went -- so the predicates are gathered by the path with its positional
    /// segments elided, and then run against the concrete array here.
    fn first_match(self: *Walk, arr: []const bson.Value, i: usize) UpdateError!usize {
        const q = self.opts.query orelse return self.no_match();
        var preds: std.ArrayListUnmanaged(ElemPred) = .empty;
        try collect_preds(self.arena, q, try self.query_prefix(i), &preds);
        if (preds.items.len == 0) return self.no_match();
        for (arr, 0..) |elem, k| {
            var all = true;
            for (preds.items) |p| {
                if (!matches_element(self.arena, p, elem)) {
                    all = false;
                    break;
                }
            }
            if (all) return k;
        }
        // Two predicates on one array need not agree on an element, and the
        // document still matched: `{"y.b": 3, "y.c": 2}` matches
        // `[{b: 3, c: 1}, {b: 1, c: 2}]` without either element satisfying
        // both. mongod answers 1 here; this answers 0. Recorded in PLAN §6
        // rather than guessed at -- the rule mongod uses is an artefact of
        // which predicate last wrote its match position.
        for (arr, 0..) |elem, k| {
            for (preds.items) |p| if (matches_element(self.arena, p, elem)) return k;
        }
        return self.no_match();
    }

    fn no_match(self: *Walk) UpdateError {
        note(self.opts.diag, self.path.text, "$");
        return error.NoPositionalMatch;
    }

    fn query_prefix(self: *Walk, i: usize) UpdateError![]const u8 {
        var parts: [max_path_segments][]const u8 = undefined;
        var n: usize = 0;
        for (self.path.segs[0..i]) |seg| switch (seg) {
            .literal => |lit| {
                parts[n] = lit;
                n += 1;
            },
            else => {},
        };
        return std.mem.join(self.arena, ".", parts[0..n]);
    }
};

fn child_value(container: ?bson.Value, key: []const u8) ?bson.Value {
    return switch (container orelse return null) {
        .doc => |sub| bson.get_pair(sub, key),
        .array => |arr| blk: {
            const index = parse_index(key) orelse break :blk null;
            break :blk if (index < arr.len) arr[index] else null;
        },
        else => null,
    };
}

/// A predicate about one array element.
const ElemPred = union(enum) {
    /// Keys rewritten onto `elem_key`, matched against `{e: <element>}`.
    wrapped: []const bson.Pair,
    /// `$elemMatch`'s own document, matched against the element directly.
    direct: []const bson.Pair,
};

fn matches_element(arena: std.mem.Allocator, pred: ElemPred, elem: bson.Value) bool {
    switch (pred) {
        .wrapped => |pairs| {
            const wrapper = [_]bson.Pair{.{ .key = elem_key, .value = elem }};
            return query.matches(
                arena,
                &.{ .arena = undefined, .pairs = pairs },
                &.{ .arena = undefined, .pairs = &wrapper },
            ) catch false;
        },
        .direct => |pairs| {
            const sub = switch (elem) {
                .doc => |d| d,
                else => return false,
            };
            return query.matches(
                arena,
                &.{ .arena = undefined, .pairs = pairs },
                &.{ .arena = undefined, .pairs = sub },
            ) catch false;
        },
    }
}

/// Re-point a predicate's keys from whatever they were written against onto
/// `elem_key`: `i.b` with `prefix_len` 1 becomes `e.b`, and `i` becomes `e`.
fn rewrite_keys(
    arena: std.mem.Allocator,
    pairs: []const bson.Pair,
    prefix_len: usize,
) UpdateError![]const bson.Pair {
    const out = try arena.alloc(bson.Pair, pairs.len);
    for (pairs, 0..) |p, i| {
        out[i] = .{
            .key = try std.mem.concat(arena, u8, &.{ elem_key, p.key[prefix_len..] }),
            .value = p.value,
        };
    }
    return out;
}

/// An array filter's predicate, re-pointed onto `elem_key` through whatever
/// logical operators it was written with.
///
/// `{$or: [{"i.b": 3}]}` becomes `{$or: [{"e.b": 3}]}`, which the matcher
/// already knows how to answer -- `query.match_top_level` walks the same three
/// operators. Only the leaf field names move; the operators are copied through.
///
/// `bind_array_filters` has already walked this tree and refused every shape
/// that is not an array of documents, so the two `assert`s here are checking a
/// established fact rather than validating input.
fn rewrite_filter(
    arena: std.mem.Allocator,
    pairs: []const bson.Pair,
    prefix_len: usize,
    depth: usize,
) UpdateError![]const bson.Pair {
    assert(depth < max_filter_depth);
    var out: std.ArrayListUnmanaged(bson.Pair) = .empty;
    try out.ensureTotalCapacity(arena, pairs.len);
    for (pairs) |p| switch (classify_filter_key(p.key)) {
        // Carried no meaning to mongod and carries none here. Kept, it would
        // reach a matcher that reads an unknown `$`-name as "no match".
        .comment => continue,
        .logical => {
            assert(p.value == .array);
            const branches = p.value.array;
            const copies = try arena.alloc(bson.Value, branches.len);
            for (branches, 0..) |b, i| {
                assert(b == .doc);
                copies[i] = .{ .doc = try rewrite_filter(arena, b.doc, prefix_len, depth + 1) };
            }
            out.appendAssumeCapacity(.{ .key = p.key, .value = .{ .array = copies } });
        },
        .field => out.appendAssumeCapacity(.{
            .key = try std.mem.concat(arena, u8, &.{ elem_key, p.key[prefix_len..] }),
            .value = p.value,
        }),
        // Refused while binding. Asserted rather than left `unreachable`,
        // which in this project's default ReleaseFast build is a promise to
        // the optimizer instead of a check.
        .not_allowed, .unknown => assert(false),
    };
    return out.items;
}

/// The query's predicates about elements of the array at `prefix`.
///
/// `$and` is descended into because a driver writes one whenever two
/// predicates share a field; `$or` is not, because an element satisfying one
/// branch says nothing about the document having matched through it.
fn collect_preds(
    arena: std.mem.Allocator,
    q: []const bson.Pair,
    prefix: []const u8,
    out: *std.ArrayListUnmanaged(ElemPred),
) UpdateError!void {
    for (q) |p| {
        if (std.mem.eql(u8, p.key, "$and")) {
            const branches = switch (p.value) {
                .array => |a| a,
                else => continue,
            };
            for (branches) |b| switch (b) {
                .doc => |sub| try collect_preds(arena, sub, prefix, out),
                else => {},
            };
            continue;
        }
        if (!std.mem.startsWith(u8, p.key, prefix)) continue;
        const rest = p.key[prefix.len..];
        if (rest.len != 0 and rest[0] != '.') continue;
        if (rest.len == 0) {
            if (p.value == .doc) {
                if (bson.get_pair(p.value.doc, "$elemMatch")) |em| {
                    if (em == .doc) {
                        try out.append(arena, .{ .direct = em.doc });
                        continue;
                    }
                }
            }
        }
        try out.append(arena, .{ .wrapped = try rewrite_keys(arena, &.{p}, prefix.len) });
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
    opts: Options,
) UpdateError!void {
    // Every operator's argument is a document of path/operand pairs, so the
    // shape is checked once here rather than at the top of each.
    const ops = doc_pairs(value) orelse return error.InvalidUpdate;
    if (std.mem.eql(u8, op, "$set")) return op_set(arena, pairs, ops, opts);
    // `$setOnInsert` is `$set` on the branch that inserts and nothing at all
    // on the branch that updates -- including its `_id` rule, which is why it
    // does not go through `op_set`: writing `_id` is allowed on a document
    // being built and refused on one being rewritten. Measured.
    if (std.mem.eql(u8, op, "$setOnInsert")) {
        if (!opts.inserting) return;
        return op_set_on_insert(arena, pairs, ops, opts);
    }
    if (std.mem.eql(u8, op, "$currentDate")) return op_current_date(arena, pairs, ops, opts);
    if (std.mem.eql(u8, op, "$unset")) return op_unset(arena, pairs, ops, opts);
    if (std.mem.eql(u8, op, "$bit")) return op_bit(arena, pairs, ops, opts);
    if (std.mem.eql(u8, op, "$inc")) return op_arith(arena, pairs, ops, opts, .add);
    if (std.mem.eql(u8, op, "$mul")) return op_arith(arena, pairs, ops, opts, .mul);
    if (std.mem.eql(u8, op, "$min")) return op_extremum(arena, pairs, ops, opts, .lt);
    if (std.mem.eql(u8, op, "$max")) return op_extremum(arena, pairs, ops, opts, .gt);
    if (std.mem.eql(u8, op, "$push")) return op_push(arena, pairs, ops, opts);
    if (std.mem.eql(u8, op, "$pull")) return op_pull(arena, pairs, ops, opts);
    if (std.mem.eql(u8, op, "$addToSet")) return op_add_to_set(arena, pairs, ops, opts);
    if (std.mem.eql(u8, op, "$pop")) return op_pop(arena, pairs, ops, opts);
    if (std.mem.eql(u8, op, "$pullAll")) return op_pull_all(arena, pairs, ops, opts);
    if (std.mem.eql(u8, op, "$rename")) return op_rename(arena, pairs, ops, opts);
    return error.InvalidUpdate;
}

fn op_set(
    arena: std.mem.Allocator,
    pairs: *std.ArrayListUnmanaged(bson.Pair),
    ops: []const bson.Pair,
    opts: Options,
) UpdateError!void {
    for (ops) |p| {
        if (std.mem.eql(u8, p.key, "_id")) return error.ImmutableId;
        for (try resolve(arena, pairs.items, p.key, opts)) |segs| {
            try set_path(arena, pairs, segs, try bson.copy_value(arena, p.value), p.key, opts.diag);
        }
    }
}

fn op_set_on_insert(
    arena: std.mem.Allocator,
    pairs: *std.ArrayListUnmanaged(bson.Pair),
    ops: []const bson.Pair,
    opts: Options,
) UpdateError!void {
    for (ops) |p| {
        for (try resolve(arena, pairs.items, p.key, opts)) |segs| {
            try set_path(arena, pairs, segs, try bson.copy_value(arena, p.value), p.key, opts.diag);
        }
    }
}

/// `$currentDate`: write the clock, as a date or as a BSON timestamp.
///
/// The operand says which. A bool -- **either** bool, measured: `false` writes
/// a date too, the value is ignored -- means a date; `{$type: "date"}` and
/// `{$type: "timestamp"}` say so; anything else is refused.
fn op_current_date(
    arena: std.mem.Allocator,
    pairs: *std.ArrayListUnmanaged(bson.Pair),
    ops: []const bson.Pair,
    opts: Options,
) UpdateError!void {
    const now = opts.now_ms;
    for (ops) |p| {
        const value: bson.Value = switch (try current_date_kind(p.value, opts, p.key)) {
            .date => .{ .datetime = now },
            // A BSON timestamp is seconds in the high 32 bits and an ordinal
            // in the low ones. mongod fills the ordinal from the oplog; a
            // standalone has no oplog, so it is 1 -- the same answer twice in
            // one second is the same timestamp, which nothing here reads.
            .timestamp => .{ .timestamp = (@as(u64, @intCast(@divFloor(now, 1000))) << 32) | 1 },
        };
        for (try resolve(arena, pairs.items, p.key, opts)) |segs| {
            try set_path(arena, pairs, segs, value, p.key, opts.diag);
        }
    }
}

fn current_date_kind(
    v: bson.Value,
    opts: Options,
    path: []const u8,
) UpdateError!enum { date, timestamp } {
    switch (v) {
        .bool => return .date,
        .doc => |spec| {
            const t = bson.get_pair(spec, "$type") orelse {
                note(opts.diag, path, "");
                return error.BadCurrentDateType;
            };
            if (t == .string) {
                if (std.mem.eql(u8, t.string, "date")) return .date;
                if (std.mem.eql(u8, t.string, "timestamp")) return .timestamp;
            }
            note(opts.diag, path, "");
            return error.BadCurrentDateType;
        },
        else => {
            if (opts.diag) |d| d.* = .{ .path = path, .other = v.type_name() };
            return error.BadCurrentDateOperand;
        },
    }
}

fn op_unset(
    arena: std.mem.Allocator,
    pairs: *std.ArrayListUnmanaged(bson.Pair),
    ops: []const bson.Pair,
    opts: Options,
) UpdateError!void {
    for (ops) |p| {
        for (try resolve(arena, pairs.items, p.key, opts)) |segs| {
            unset_path(arena, pairs, segs);
        }
    }
}

/// `$bit`, whose every rule was measured against mongod 8.3.7 rather than
/// reasoned about, because two of them are not what the documentation suggests.
///
///   - **A missing field is created**, from 0: `{$bit: {gone: {or: 4}}}` writes
///     4. The natural guess is that `$bit` only touches what is there.
///   - **A `long` operand widens the field.** An int32 `8` under `{or: <long>16}`
///     comes back an int64 24, not an int32 -- so the type of the *operand*
///     decides the type of the result whenever either is 64-bit.
///   - The field must be integral and so must the operand; a double is refused
///     on either side, and the two have different sentences.
///
/// mongod applies these to a field it will not read as a number, which is why
/// the field check is on the *stored* value and the operand check is before the
/// scan: the same split `$inc` makes.
fn op_bit(
    arena: std.mem.Allocator,
    pairs: *std.ArrayListUnmanaged(bson.Pair),
    ops: []const bson.Pair,
    opts: Options,
) UpdateError!void {
    for (ops) |p| {
        const spec = doc_pairs(p.value) orelse {
            if (opts.diag) |d| d.* = .{ .path = p.key, .other = p.value.type_name() };
            return error.BitNeedsDocument;
        };
        for (spec) |b| {
            const which = bit_op_of(b.key) orelse {
                if (opts.diag) |d| d.* = .{ .path = p.key, .segment = b.key, .element = b };
                return error.BitUnknownOperator;
            };
            const operand = int_of(b.value) orelse {
                if (opts.diag) |d| d.* = .{ .path = p.key, .other = b.value.type_name(), .element = b };
                return error.BitOperandNotIntegral;
            };
            for (try resolve(arena, pairs.items, p.key, opts)) |segs| {
                // Absent starts from 0, so `and` clears and `or`/`xor` write the
                // operand -- which is the measured behaviour and not a shortcut.
                const current = get_value(pairs.items, segs) orelse bson.Value{ .int32 = 0 };
                const stored = int_of(current) orelse {
                    // mongod names the *document* here, by its `_id`, and not
                    // the path -- "…non-integral type._id: 1 has the field s of
                    // non-integer type string". Measured; the path is the guess.
                    if (opts.diag) |d| d.* = .{
                        .path = p.key,
                        .segment = last_segment(p.key),
                        .other = current.type_name(),
                        .element = find_pair_value(pairs.items, "_id"),
                    };
                    return error.BitOnNonIntegral;
                };
                const result: i64 = switch (which) {
                    .bit_and => stored & operand,
                    .bit_or => stored | operand,
                    .bit_xor => stored ^ operand,
                };
                // The width follows the widest of the two, which is what mongod
                // does: an int32 field under a long operand comes back a long.
                const wide = current == .int64 or b.value == .int64;
                const value: bson.Value = if (wide or result > std.math.maxInt(i32) or result < std.math.minInt(i32))
                    .{ .int64 = result }
                else
                    .{ .int32 = @intCast(result) };
                try set_path(arena, pairs, segs, value, p.key, opts.diag);
            }
        }
    }
}

const BitOp = enum { bit_and, bit_or, bit_xor };

fn bit_op_of(name: []const u8) ?BitOp {
    if (std.mem.eql(u8, name, "and")) return .bit_and;
    if (std.mem.eql(u8, name, "or")) return .bit_or;
    if (std.mem.eql(u8, name, "xor")) return .bit_xor;
    return null;
}

/// An integral value as an i64, or null. A double is *not* integral here even
/// when it holds a whole number: mongod refuses `{and: 1.0}` by type, not by
/// value, and its sentence names the type.
fn int_of(v: bson.Value) ?i64 {
    return switch (v) {
        .int32 => |i| i,
        .int64 => |i| i,
        else => null,
    };
}

/// The `_id` element of the document being updated, for the one message that
/// names it. Null when there is none, which an upsert's in-progress document
/// can be -- the sentence then leaves it out rather than inventing one.
fn find_pair_value(pairs: []const bson.Pair, key: []const u8) ?bson.Pair {
    for (pairs) |p| if (std.mem.eql(u8, p.key, key)) return p;
    return null;
}

fn last_segment(path: []const u8) []const u8 {
    var it = std.mem.splitBackwardsScalar(u8, path, '.');
    return it.first();
}

/// `$inc` and `$mul`, which differ only in the operation and in what an absent
/// field starts from: `$inc` from 0 because adding leaves the operand, `$mul`
/// from 0 because multiplying does too -- so `{$mul: {gone: 5}}` writes 0, not
/// 5. Measured; the natural guess is the other one.
fn op_arith(
    arena: std.mem.Allocator,
    pairs: *std.ArrayListUnmanaged(bson.Pair),
    ops: []const bson.Pair,
    opts: Options,
    comptime kind: enum { add, mul },
) UpdateError!void {
    for (ops) |p| {
        // The operand is checked before the paths are resolved, so an operand
        // that is not a number is one answer for the whole update rather than
        // one per element a positional segment reached.
        const op_name = if (kind == .add) "$inc" else "$mul";
        if (!p.value.is_number()) {
            note(opts.diag, p.key, op_name);
            return error.NotNumericOperand;
        }
        for (try resolve(arena, pairs.items, p.key, opts)) |segs| {
            const current = get_value(pairs.items, segs) orelse bson.Value{ .int32 = 0 };
            if (!current.is_number()) {
                if (opts.diag) |d| d.* = .{ .path = p.key, .segment = op_name, .other = current.type_name() };
                return error.NotNumericField;
            }
            const result = switch (kind) {
                .add => try numeric_add(current, p.value),
                .mul => try numeric_mul(current, p.value),
            };
            try set_path(arena, pairs, segs, result, p.key, opts.diag);
        }
    }
}

/// `$min` and `$max`, which are not numeric operators at all: they compare in
/// BSON canonical order, so `{$min: {s: 5}}` on `s: "b"` writes 5 because a
/// number ranks below a string. An absent field is always written -- there is
/// nothing to be smaller or larger than.
fn op_extremum(
    arena: std.mem.Allocator,
    pairs: *std.ArrayListUnmanaged(bson.Pair),
    ops: []const bson.Pair,
    opts: Options,
    comptime want: std.math.Order,
) UpdateError!void {
    for (ops) |p| {
        for (try resolve(arena, pairs.items, p.key, opts)) |segs| {
            if (get_value(pairs.items, segs)) |current| {
                if (bson.compare(p.value, current) != want) continue;
            }
            try set_path(arena, pairs, segs, try bson.copy_value(arena, p.value), p.key, opts.diag);
        }
    }
}

/// `$push`'s modifiers, in the order mongod applies them.
///
/// Absent `$each` there are no modifiers at all: `{$push: {t: {$slice: 1}}}`
/// pushes the document `{$slice: 1}` as a value. Measured, and it is what
/// makes `$each` the flag rather than a member of the set.
const PushModifiers = struct {
    each: []const bson.Value,
    /// Where the new elements go. Negative counts back from the end.
    position: ?i64 = null,
    /// Ascending/descending over whole elements, or a document naming the
    /// fields of them to order by. Held as it was written: `check_push_sort`
    /// has already refused every shape `sort_elements` cannot read, so the
    /// comparison re-reads the operand rather than a parsed copy of it -- which
    /// is what lets a sort pattern hold any number of fields without this file
    /// allocating one.
    sort: ?bson.Value = null,
    /// Keep the first n, or with a negative n the last -n. Applied last, and
    /// on its own it truncates without adding anything.
    slice: ?i64 = null,
};

fn parse_push_modifiers(spec: []const bson.Pair, opts: Options, path: []const u8) UpdateError!PushModifiers {
    var m = PushModifiers{ .each = &.{} };
    for (spec) |p| {
        if (std.mem.eql(u8, p.key, "$each")) {
            m.each = switch (p.value) {
                .array => |a| a,
                else => {
                    note(opts.diag, path, "$push");
                    return error.BadEach;
                },
            };
            continue;
        }
        const numeric: ?i64 = if (p.value.is_number()) @intFromFloat(@trunc(p.value.as_f128())) else null;
        if (std.mem.eql(u8, p.key, "$position")) {
            m.position = numeric orelse return bad_modifier(opts, path, "$position");
            continue;
        }
        if (std.mem.eql(u8, p.key, "$slice")) {
            m.slice = numeric orelse return bad_modifier(opts, path, "$slice");
            continue;
        }
        if (std.mem.eql(u8, p.key, "$sort")) {
            try check_push_sort(p.value, opts);
            m.sort = p.value;
            continue;
        }
        // An unknown `$`-prefixed key beside `$each` is a typo, not a field of
        // a document being pushed: the document is `$each`'s elements, not
        // this one.
        return bad_modifier(opts, path, p.key);
    }
    return m;
}

fn bad_modifier(opts: Options, path: []const u8, name: []const u8) UpdateError {
    note(opts.diag, path, name);
    return error.BadPushModifier;
}

fn op_push(
    arena: std.mem.Allocator,
    pairs: *std.ArrayListUnmanaged(bson.Pair),
    ops: []const bson.Pair,
    opts: Options,
) UpdateError!void {
    for (ops) |p| {
        const mods: ?PushModifiers = if (each_of(p.value) != null)
            try parse_push_modifiers(p.value.doc, opts, p.key)
        else
            null;
        for (try resolve(arena, pairs.items, p.key, opts)) |segs| {
            var items: std.ArrayListUnmanaged(bson.Value) = .empty;
            defer items.deinit(arena);
            if (get_value(pairs.items, segs)) |current| switch (current) {
                .array => |arr| try items.appendSlice(arena, arr),
                .null => {},
                else => return error.InvalidUpdate, // non-array field
            };
            if (mods) |m| {
                try insert_each(arena, &items, m);
                if (m.sort) |key| sort_elements(items.items, key);
                if (m.slice) |n| {
                    const kept = slice_range(items.items.len, n);
                    std.mem.copyForwards(bson.Value, items.items[0..kept.len], kept.of(items.items));
                    items.shrinkRetainingCapacity(kept.len);
                }
            } else {
                try items.append(arena, try bson.copy_value(arena, p.value));
            }
            try set_path(arena, pairs, segs, .{ .array = try items.toOwnedSlice(arena) }, p.key, opts.diag);
        }
    }
}

fn insert_each(
    arena: std.mem.Allocator,
    items: *std.ArrayListUnmanaged(bson.Value),
    m: PushModifiers,
) UpdateError!void {
    const at: usize = if (m.position) |pos| blk: {
        if (pos >= 0) break :blk @min(@as(usize, @intCast(pos)), items.items.len);
        // Counted back from the end, and clamped at the front rather than
        // wrapping: `$position: -99` on a two-element array is 0.
        const back: usize = @intCast(-pos);
        break :blk items.items.len -| back;
    } else items.items.len;
    for (m.each, 0..) |item, i| {
        try items.insert(arena, at + i, try bson.copy_value(arena, item));
    }
}

/// Which elements a `$slice` keeps. A non-negative `n` keeps the first `n`; a
/// negative one keeps the **last** `-n`, which is the shape a capped log uses
/// and the half that is easy to get backwards.
fn slice_range(len: usize, n: i64) struct {
    start: usize,
    len: usize,

    fn of(self: @This(), items: []bson.Value) []bson.Value {
        return items[self.start .. self.start + self.len];
    }
} {
    if (n >= 0) return .{ .start = 0, .len = @min(len, @as(usize, @intCast(n))) };
    const keep = @min(len, @as(usize, @intCast(-n)));
    return .{ .start = len - keep, .len = keep };
}

/// Everything `$sort` refuses, judged without a document.
///
/// It runs from `parse_push_modifiers`, which `validate` calls before the scan,
/// so a malformed `$sort` is refused whether or not the update matched
/// anything -- which is what mongod does, measured: `{$sort: {}}` against a
/// filter matching no document is still an error.
///
/// mongod's rule for a direction is *not* a key pattern's: `$sort: 2` is
/// refused where `createIndex({a: 2})` is accepted. Six sentences, measured on
/// 8.3.7, and the pair that differ by one character (`The $sort element value`
/// for the whole-element form, `The sort element value` for a field of one) are
/// two of them.
fn check_push_sort(key: bson.Value, opts: Options) UpdateError!void {
    const pairs = switch (key) {
        .doc => |d| d,
        else => {
            if (!key.is_number()) return error.BadPushSortOperand;
            if (!is_sort_direction(key)) return error.BadPushSortWhole;
            return;
        },
    };
    if (pairs.len == 0) return error.EmptySortPattern;
    for (pairs) |p| {
        if (p.key.len == 0) return error.EmptySortField;
        if (has_empty_part(p.key)) {
            note(opts.diag, "", p.key);
            return error.DottedSortFieldEmptyPart;
        }
        if (!is_sort_direction(p.value)) return error.BadSortElementValue;
    }
}

/// A `$sort` direction: exactly 1 or -1, in any numeric type. `1.0` and a
/// `long` 1 are both accepted -- measured, and the reason the test is on the
/// value rather than on the tag.
fn is_sort_direction(v: bson.Value) bool {
    if (!v.is_number()) return false;
    const n = v.as_f128();
    return n == 1 or n == -1;
}

/// Whether a dotted path has an empty segment: `p..q`, `p.`, `.q`. An empty
/// *whole* name is `EmptySortField` and is tested before this.
fn has_empty_part(path: []const u8) bool {
    if (std.mem.indexOfScalar(u8, path, '.') == null) return false;
    var it = std.mem.splitScalar(u8, path, '.');
    while (it.next()) |seg| if (seg.len == 0) return true;
    return false;
}

/// `$sort: 1` orders whole elements; `$sort: {a: 1, b: -1}` orders on fields of
/// them, in the order written, which is only meaningful when they are
/// documents -- an element that is not one, or that lacks the field, sorts as
/// null, the same rank a missing field has everywhere else here.
///
/// The operand is read as it was written rather than parsed into a list of
/// keys: a pattern may name any number of fields, and re-reading a handful of
/// pairs per comparison is what keeps that unbounded without an allocation.
/// `check_push_sort` has already refused everything this cannot read.
const ElementSort = struct {
    key: bson.Value,

    fn value_at(path: []const u8, v: bson.Value) bson.Value {
        const sub = switch (v) {
            .doc => |d| d,
            else => return .null,
        };
        var segs: [max_path_segments][]const u8 = undefined;
        const n = split_path(path, &segs) orelse return .null;
        return get_value(sub, segs[0..n]) orelse .null;
    }

    fn less(self: ElementSort, a: bson.Value, b: bson.Value) bool {
        switch (self.key) {
            .doc => |pairs| {
                for (pairs) |p| {
                    const order = bson.compare(value_at(p.key, a), value_at(p.key, b));
                    if (order == .eq) continue;
                    return if (is_descending(p.value)) order == .gt else order == .lt;
                }
                // Equal on every key: `std.mem.sort` is stable, so the two keep
                // the order they had. mongod's does too -- measured.
                return false;
            },
            else => {
                const order = bson.compare(a, b);
                return if (is_descending(self.key)) order == .gt else order == .lt;
            },
        }
    }
};

fn sort_elements(items: []bson.Value, key: bson.Value) void {
    std.mem.sort(bson.Value, items, ElementSort{ .key = key }, ElementSort.less);
}

fn is_descending(v: bson.Value) bool {
    return v.is_number() and v.as_f128() < 0;
}

fn op_pull(
    arena: std.mem.Allocator,
    pairs: *std.ArrayListUnmanaged(bson.Pair),
    ops: []const bson.Pair,
    opts: Options,
) UpdateError!void {
    for (ops) |p| {
        for (try resolve(arena, pairs.items, p.key, opts)) |segs| {
            const current = get_value(pairs.items, segs) orelse continue;
            const arr = switch (current) {
                .array => |a| a,
                else => return error.InvalidUpdate,
            };
            var items: std.ArrayListUnmanaged(bson.Value) = .empty;
            defer items.deinit(arena);
            for (arr) |elem| {
                if (!try pull_matches(arena, p.value, elem)) {
                    try items.append(arena, elem);
                }
            }
            try set_path(arena, pairs, segs, .{ .array = try items.toOwnedSlice(arena) }, p.key, opts.diag);
        }
    }
}

/// `$addToSet`: append what the array does not already hold.
///
/// "Already hold" is `bson.compare` equality, which is exactly mongod's: an
/// int32 `2` and a double `2.0` are one value, and two documents with the same
/// fields in a different order are two -- because `compare_docs` walks the
/// pairs positionally and tie-breaks on the key.
fn op_add_to_set(
    arena: std.mem.Allocator,
    pairs: *std.ArrayListUnmanaged(bson.Pair),
    ops: []const bson.Pair,
    opts: Options,
) UpdateError!void {
    for (ops) |p| {
        // `$each` is a modifier only here and under `$push`; anywhere else a
        // document operand is the value being added.
        const candidates: []const bson.Value = if (each_of(p.value)) |each| switch (each) {
            .array => |a| a,
            else => {
                note(opts.diag, p.key, "$addToSet");
                return error.BadEach;
            },
        } else &.{p.value};

        for (try resolve(arena, pairs.items, p.key, opts)) |segs| {
            var items: std.ArrayListUnmanaged(bson.Value) = .empty;
            defer items.deinit(arena);
            if (get_value(pairs.items, segs)) |current| switch (current) {
                .array => |arr| try items.appendSlice(arena, arr),
                .null => {},
                else => {
                    note(opts.diag, p.key, "$addToSet");
                    return error.NotAnArrayField;
                },
            };
            for (candidates) |c| {
                if (holds(items.items, c)) continue;
                try items.append(arena, try bson.copy_value(arena, c));
            }
            try set_path(arena, pairs, segs, .{ .array = try items.toOwnedSlice(arena) }, p.key, opts.diag);
        }
    }
}

fn holds(items: []const bson.Value, v: bson.Value) bool {
    for (items) |item| if (bson.compare(item, v) == .eq) return true;
    return false;
}

/// The `$each` of a modifier document, or null when the operand is a value.
///
/// Presence of `$each` is what makes an operand a modifier document at all --
/// measured: `{$push: {t: {$slice: 1}}}` pushes `{$slice: 1}` as a value.
fn each_of(v: bson.Value) ?bson.Value {
    const doc = doc_pairs(v) orelse return null;
    return bson.get_pair(doc, "$each");
}

/// `$pop`: remove one element from an end. `1` is the last, `-1` the first.
///
/// An empty array and an absent field are both no-ops rather than errors, so
/// the only refusals are the argument and the field's type.
fn op_pop(
    arena: std.mem.Allocator,
    pairs: *std.ArrayListUnmanaged(bson.Pair),
    ops: []const bson.Pair,
    opts: Options,
) UpdateError!void {
    for (ops) |p| {
        if (!p.value.is_number()) {
            note(opts.diag, p.key, "");
            return error.BadPopArgument;
        }
        const n = p.value.as_f128();
        if (n != 1 and n != -1) {
            note(opts.diag, p.key, "");
            return error.BadPopArgument;
        }
        for (try resolve(arena, pairs.items, p.key, opts)) |segs| {
            const current = get_value(pairs.items, segs) orelse continue;
            const arr = switch (current) {
                .array => |a| a,
                else => {
                    note(opts.diag, p.key, "$pop");
                    return error.NotAnArrayPathElement;
                },
            };
            if (arr.len == 0) continue;
            const kept = if (n == 1) arr[0 .. arr.len - 1] else arr[1..];
            try set_path(arena, pairs, segs, .{ .array = try arena.dupe(bson.Value, kept) }, p.key, opts.diag);
        }
    }
}

/// `$pullAll`: remove every element equal to any of the listed values.
///
/// The difference from `$pull` is the whole of it: `$pull` takes a *predicate*
/// and `$pullAll` takes values, compared whole. `{$pull: {t: {a: 1}}}` matches
/// elements having `a: 1`; `{$pullAll: {t: [{a: 1}]}}` matches elements that
/// *are* `{a: 1}`.
fn op_pull_all(
    arena: std.mem.Allocator,
    pairs: *std.ArrayListUnmanaged(bson.Pair),
    ops: []const bson.Pair,
    opts: Options,
) UpdateError!void {
    for (ops) |p| {
        const wanted = switch (p.value) {
            .array => |a| a,
            else => {
                if (opts.diag) |d| d.* = .{ .path = p.key, .other = p.value.type_name() };
                return error.PullAllNeedsArray;
            },
        };
        for (try resolve(arena, pairs.items, p.key, opts)) |segs| {
            const current = get_value(pairs.items, segs) orelse continue;
            const arr = switch (current) {
                .array => |a| a,
                else => {
                    note(opts.diag, p.key, "$pullAll");
                    return error.NotAnArrayField;
                },
            };
            var items: std.ArrayListUnmanaged(bson.Value) = .empty;
            defer items.deinit(arena);
            for (arr) |elem| {
                if (holds(wanted, elem)) continue;
                try items.append(arena, elem);
            }
            try set_path(arena, pairs, segs, .{ .array = try items.toOwnedSlice(arena) }, p.key, opts.diag);
        }
    }
}

/// `$rename` alone keeps the plain split: `validate` has already refused a
/// positional path on either end of it, which is what mongod does too.
fn op_rename(
    arena: std.mem.Allocator,
    pairs: *std.ArrayListUnmanaged(bson.Pair),
    ops: []const bson.Pair,
    opts: Options,
) UpdateError!void {
    for (ops) |p| {
        if (p.value != .string) return error.InvalidUpdate;
        if (std.mem.eql(u8, p.key, "_id") or std.mem.eql(u8, p.value.string, "_id")) return error.ImmutableId;
        var old_segs: [max_path_segments][]const u8 = undefined;
        const old_n = split_path(p.key, &old_segs) orelse return error.InvalidUpdate;
        const v = get_value(pairs.items, old_segs[0..old_n]) orelse continue; // no-op when absent
        unset_path(arena, pairs, old_segs[0..old_n]);
        var new_segs: [max_path_segments][]const u8 = undefined;
        const new_n = split_path(p.value.string, &new_segs) orelse return error.InvalidUpdate;
        try set_path(arena, pairs, new_segs[0..new_n], v, p.value.string, opts.diag);
    }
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
        try pairs.append(arena, .{
            .key = try arena.dupe(u8, segs[0]),
            .value = try create_path(arena, segs[1..], value),
        });
        return;
    };
    pairs.items[idx].value = try set_in_value(
        arena,
        pairs.items[idx].value,
        pairs.items[idx].key,
        segs[1..],
        value,
        path,
        diag,
    );
}

/// The value a path names when nothing along it exists yet: nested documents,
/// one per segment, however the segments are spelled.
///
/// **A numeric segment does not make an array.** `$set: {"z.0.b": 1}` on a
/// document with no `z` writes `{z: {"0": {b: 1}}}` on mongod, not
/// `{z: [{b: 1}]}` -- measured, and this file wrote the array. Nothing in an
/// update path ever brings an array into being; a path only ever *descends*
/// into one that is already there. The old rule read the next segment and
/// guessed, so `{"scores.0": 90}` on a fresh document produced a shape the
/// client never asked for and every later read of `scores.0` agreed with,
/// which is what made it invisible.
fn create_path(
    arena: std.mem.Allocator,
    segs: []const []const u8,
    value: bson.Value,
) UpdateError!bson.Value {
    var built = value;
    var i = segs.len;
    while (i > 0) {
        i -= 1;
        const pair = try arena.alloc(bson.Pair, 1);
        pair[0] = .{ .key = try arena.dupe(u8, segs[i]), .value = built };
        built = .{ .doc = pair };
    }
    return built;
}

/// Write `value` at `segs` below `current`, returning what `current` becomes.
///
/// The rule mongod enforces and this file did not: **a path descends into a
/// document or an array, and through nothing else.** A segment below a scalar
/// -- a number, a string, a bool, or an explicit null -- is `PathNotViable`,
/// and the document is left alone. This file replaced whatever it found with
/// a document, so `$set: {"y.a.b": 1}` on `y: {a: 7}` answered ok: 1 having
/// silently destroyed the 7.
///
/// Padding is the exception that makes this more than "refuse a non-document":
/// `$set: {"y.3.b": 1}` on a two-element array *is* a legal creation, and the
/// nulls it appends are created rather than found. So the test is not on the
/// element's type alone but on whether the index existed a moment ago.
fn set_in_value(
    arena: std.mem.Allocator,
    current: bson.Value,
    /// The key `current` sits under. Carried only so a refusal can name the
    /// element mongod names: "Cannot create field 'b' in element {a: 7}" is
    /// about `a`, which is one level above the segment being created.
    current_key: []const u8,
    segs: []const []const u8,
    value: bson.Value,
    path: []const u8,
    diag: ?*Diagnostic,
) UpdateError!bson.Value {
    assert(segs.len >= 1);
    switch (current) {
        .doc => |sub| {
            var sub_pairs = try copy_to_list(bson.Pair, arena, sub);
            defer sub_pairs.deinit(arena);
            try set_path(arena, &sub_pairs, segs, value, path, diag);
            return .{ .doc = try sub_pairs.toOwnedSlice(arena) };
        },
        .array => |arr| {
            const index = parse_index(segs[0]) orelse {
                // A non-numeric segment under an array is never a field to
                // create. This branch used to read "treat as non-array:
                // replace with a doc" and did exactly that -- `y.nope.b`
                // turned `y: [{b: 3}]` into `y: {nope: {b: 2}}`, discarding
                // every element and answering ok: 1.
                //
                // The positional spellings took this same branch and are the
                // reason it was found; they are refused earlier, by
                // `reject_positional`. What reaches here is the rest of the
                // class: a plain field name, and a `$`-prefixed one that is
                // not positional.
                refuse_path(diag, path, segs[0], current_key, current);
                return error.PathNotViable;
            };
            var items = try copy_to_list(bson.Value, arena, arr);
            defer items.deinit(arena);
            const existed = index < items.items.len;
            if (!existed) try items.appendNTimes(arena, .null, index + 1 - items.items.len);
            items.items[index] = if (segs.len == 1)
                value
            else if (existed)
                try set_in_value(arena, items.items[index], segs[0], segs[1..], value, path, diag)
            else
                try create_path(arena, segs[1..], value);
            return .{ .array = try items.toOwnedSlice(arena) };
        },
        else => {
            refuse_path(diag, path, segs[0], current_key, current);
            return error.PathNotViable;
        },
    }
}

/// Name the segment that could not be created and what was in its way. mongod
/// renders the offending element itself ("Cannot create field 'b' in element
/// {a: 7}"); nothing here formats a BSON value as text, so the type is what
/// the sentence carries instead.
fn refuse_path(
    diag: ?*Diagnostic,
    path: []const u8,
    segment: []const u8,
    blocker_key: []const u8,
    blocker: bson.Value,
) void {
    if (diag) |d| d.* = .{
        .path = path,
        .segment = segment,
        .other = blocker.type_name(),
        .element = .{ .key = blocker_key, .value = blocker },
    };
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
        // Unsetting an element leaves a null in its place rather than
        // shortening the array: measured on both `$unset: {"y.0": ""}` and
        // `$unset: {"y.$[]": ""}`, which is the same rule reached two ways.
        .array => |arr| {
            const index = parse_index(segs[1]) orelse return;
            if (index >= arr.len) return;
            var items = copy_to_list(bson.Value, arena, arr) catch return;
            if (segs.len == 2) {
                items.items[index] = .null;
            } else switch (items.items[index]) {
                .doc => |sub| {
                    var sub_pairs = copy_to_list(bson.Pair, arena, sub) catch return;
                    unset_path(arena, &sub_pairs, segs[2..]);
                    items.items[index] = .{ .doc = sub_pairs.items };
                },
                else => return,
            }
            pairs.items[idx].value = .{ .array = items.items };
        },
        else => {},
    }
}

fn pull_matches(arena: std.mem.Allocator, condition: bson.Value, elem: bson.Value) UpdateError!bool {
    switch (condition) {
        .doc => |cond_pairs| {
            // Field-level operators apply to the **element itself**:
            // `$pull: {a: {$gt: 1}}` removes every element above 1, and the
            // elements of `[1, 2]` are numbers, not documents. This branch used
            // to require the element to be a document and then look up a field
            // named after the operator with its `$` cut off -- `$gt` read as
            // the field `gt` -- so the documented form of `$pull` removed
            // nothing at all and answered ok.
            if (query.all_field_operator_keys(cond_pairs)) {
                for (cond_pairs) |p| {
                    if (!(query.value_matches_operator(arena, p.key, p.value, elem) catch |e|
                        return pull_error(e)))
                    {
                        return false;
                    }
                }
                return true;
            }
            // Anything else -- a set of fields, or a logical operator over
            // them -- is a filter about the element as a document.
            const elem_doc = switch (elem) {
                .doc => |pairs| pairs,
                else => return false,
            };
            return query.matches(
                arena,
                &.{ .arena = undefined, .pairs = cond_pairs },
                &.{ .arena = undefined, .pairs = elem_doc },
            ) catch |e| return pull_error(e);
        },
        // `$pull: {tags: /^a/}` removes the strings the pattern matches, as on
        // mongod; it used to compare the regex as a value and remove nothing.
        .regex => |r| return elem == .string and
            try query.regex_match(arena, r.pattern, r.options, elem.string),
        else => return bson.compare(condition, elem) == .eq,
    }
}

/// A matcher failure inside `$pull`: an element that cannot be read does not
/// match, as before; running out of memory or out of regex budget is the
/// update's failure, not a silent "keep the element".
fn pull_error(err: query.QueryError) UpdateError!bool {
    return switch (err) {
        error.InvalidBson => false,
        error.OutOfMemory => error.OutOfMemory,
        error.RegexTooComplex => error.RegexTooComplex,
    };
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

/// The same widening ladder as `numeric_add`: a double anywhere makes the
/// answer a double, two int32s stay int32 unless the product does not fit,
/// and an int64 overflowing is a refusal rather than a wrap.
fn numeric_mul(a: bson.Value, b: bson.Value) UpdateError!bson.Value {
    if (a == .double or b == .double) {
        const product: f64 = @floatCast(a.as_f128() * b.as_f128());
        return .{ .double = product };
    }
    if (a == .int64 or b == .int64) {
        const av: i64 = as_int64(a);
        const bv: i64 = as_int64(b);
        const product = std.math.mul(i64, av, bv) catch return error.InvalidUpdate;
        return .{ .int64 = product };
    }
    const product: i64 = @as(i64, a.int32) * b.int32;
    if (product >= std.math.minInt(i32) and product <= std.math.maxInt(i32)) {
        return .{ .int32 = @intCast(product) };
    }
    return .{ .int64 = product };
}

fn as_int64(v: bson.Value) i64 {
    return switch (v) {
        .int32 => |i| i,
        .int64 => |i| i,
        else => unreachable,
    };
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const testing = std.testing;

fn doc_of(pairs: []const bson.Pair) bson.Document {
    return .{ .arena = undefined, .pairs = pairs };
}

test "$bit, every rule of it measured against mongod" {
    // Values and refusals were compared side by side with mongod 8.3.7 in a
    // container; this pins what that comparison established, including the two
    // rules the documentation does not lead you to.
    const gpa = testing.allocator;
    const Case = struct { what: []const u8, doc: []const bson.Pair, op: []const bson.Pair, want: bson.Value };
    const cases = [_]Case{
        .{ .what = "and", .want = .{ .int32 = 1 }, .doc = &.{.{ .key = "n", .value = .{ .int32 = 5 } }}, .op = &.{
            .{ .key = "n", .value = .{ .doc = &.{.{ .key = "and", .value = .{ .int32 = 3 } }} } },
        } },
        .{ .what = "or", .want = .{ .int32 = 13 }, .doc = &.{.{ .key = "n", .value = .{ .int32 = 5 } }}, .op = &.{
            .{ .key = "n", .value = .{ .doc = &.{.{ .key = "or", .value = .{ .int32 = 8 } }} } },
        } },
        .{ .what = "xor", .want = .{ .int32 = 4 }, .doc = &.{.{ .key = "n", .value = .{ .int32 = 5 } }}, .op = &.{
            .{ .key = "n", .value = .{ .doc = &.{.{ .key = "xor", .value = .{ .int32 = 1 } }} } },
        } },
        // A missing field is created from 0, which is the first rule the
        // documentation does not lead you to.
        .{ .what = "missing field", .want = .{ .int32 = 4 }, .doc = &.{}, .op = &.{
            .{ .key = "n", .value = .{ .doc = &.{.{ .key = "or", .value = .{ .int32 = 4 } }} } },
        } },
        // And a long operand widens the field, which is the second.
        .{ .what = "long operand widens", .want = .{ .int64 = 13 }, .doc = &.{.{ .key = "n", .value = .{ .int32 = 5 } }}, .op = &.{
            .{ .key = "n", .value = .{ .doc = &.{.{ .key = "or", .value = .{ .int64 = 8 } }} } },
        } },
    };
    for (cases) |c| {
        errdefer std.debug.print("case: {s}\n", .{c.what});
        var doc = bson.Document{ .arena = std.heap.ArenaAllocator.init(gpa), .pairs = c.doc };
        defer doc.arena.deinit();
        const update: []const bson.Pair = &.{.{ .key = "$bit", .value = .{ .doc = c.op } }};
        try apply(&doc, &doc_of(update), .{});
        const got = bson.get_pair(doc.pairs, "n") orelse return error.TestExpectedField;
        try testing.expectEqual(@as(std.meta.Tag(bson.Value), c.want), @as(std.meta.Tag(bson.Value), got));
        try testing.expect(bson.compare(c.want, got) == .eq);
    }

    // The four refusals, each its own error because each is its own sentence.
    const Bad = struct { what: []const u8, doc: []const bson.Pair, op: bson.Value, want: anyerror };
    const bads = [_]Bad{
        .{ .what = "field is a string", .want = error.BitOnNonIntegral, .doc = &.{.{ .key = "n", .value = .{ .string = "x" } }}, .op = .{ .doc = &.{
            .{ .key = "n", .value = .{ .doc = &.{.{ .key = "and", .value = .{ .int32 = 1 } }} } },
        } } },
        .{ .what = "field is a double", .want = error.BitOnNonIntegral, .doc = &.{.{ .key = "n", .value = .{ .double = 1.5 } }}, .op = .{ .doc = &.{
            .{ .key = "n", .value = .{ .doc = &.{.{ .key = "and", .value = .{ .int32 = 1 } }} } },
        } } },
        .{ .what = "unknown sub-operator", .want = error.BitUnknownOperator, .doc = &.{.{ .key = "n", .value = .{ .int32 = 1 } }}, .op = .{ .doc = &.{
            .{ .key = "n", .value = .{ .doc = &.{.{ .key = "nope", .value = .{ .int32 = 1 } }} } },
        } } },
        .{ .what = "operand is not a document", .want = error.BitNeedsDocument, .doc = &.{.{ .key = "n", .value = .{ .int32 = 1 } }}, .op = .{ .doc = &.{
            .{ .key = "n", .value = .{ .int32 = 5 } },
        } } },
        .{ .what = "operand is a double", .want = error.BitOperandNotIntegral, .doc = &.{.{ .key = "n", .value = .{ .int32 = 1 } }}, .op = .{ .doc = &.{
            .{ .key = "n", .value = .{ .doc = &.{.{ .key = "and", .value = .{ .double = 1.5 } }} } },
        } } },
    };
    for (bads) |c| {
        errdefer std.debug.print("case: {s}\n", .{c.what});
        var doc = bson.Document{ .arena = std.heap.ArenaAllocator.init(gpa), .pairs = c.doc };
        defer doc.arena.deinit();
        const update: []const bson.Pair = &.{.{ .key = "$bit", .value = c.op }};
        try testing.expectError(c.want, apply(&doc, &doc_of(update), .{}));
    }
}

test "a conflict past the path bound is refused, not skipped" {
    // The bound used to stop the *check*: fill it with harmless paths and a
    // conflict behind them was accepted, applying two operators to one path.
    // That is a wrong answer in the data, so the bound now stops the update.
    const gpa = testing.allocator;
    var set_pairs: std.ArrayListUnmanaged(bson.Pair) = .empty;
    defer set_pairs.deinit(gpa);
    var names: std.ArrayListUnmanaged([]u8) = .empty;
    defer {
        for (names.items) |n| gpa.free(n);
        names.deinit(gpa);
    }
    var i: usize = 0;
    while (i < max_written_paths) : (i += 1) {
        const name = try std.fmt.allocPrint(gpa, "f{d}", .{i});
        try names.append(gpa, name);
        try set_pairs.append(gpa, .{ .key = name, .value = .{ .int32 = 1 } });
    }
    // Exactly at the bound: legal, and the check saw every one of them.
    {
        const update: []const bson.Pair = &.{
            .{ .key = "$set", .value = .{ .doc = set_pairs.items } },
        };
        try validate(update, .{});
    }
    // One past it: refused, and refused by *count* rather than by conflict --
    // the extra path collides with nothing.
    {
        try set_pairs.append(gpa, .{ .key = "spare", .value = .{ .int32 = 1 } });
        const update: []const bson.Pair = &.{
            .{ .key = "$set", .value = .{ .doc = set_pairs.items } },
        };
        try testing.expectError(error.TooManyUpdatePaths, validate(update, .{}));
    }
    // And the case the old behaviour got wrong: a real conflict behind a full
    // bound. Refused either way now, which is the point -- what must not happen
    // is `ok`.
    {
        set_pairs.items[set_pairs.items.len - 1] = .{ .key = "f0.inner", .value = .{ .int32 = 2 } };
        const update: []const bson.Pair = &.{
            .{ .key = "$set", .value = .{ .doc = set_pairs.items } },
        };
        const err = validate(update, .{});
        try testing.expect(err == error.TooManyUpdatePaths or err == error.ConflictingUpdate);
        try testing.expect(std.meta.isError(err));
    }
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
    }), .{});
    // A second update, because `$set: {new: 5}` and `$rename: {new: ...}` in
    // one document both write `new` and mongod refuses that as a conflict --
    // measured. This test used to pack them together and pass only because
    // this server had no conflict check.
    try apply(&doc, &doc_of(&.{
        .{ .key = "$rename", .value = .{ .doc = &.{.{ .key = "new", .value = .{ .string = "renamed" } }} } },
    }), .{});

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
    }), .{});
    try testing.expectEqual(@as(usize, 3), bson.get_pair(doc.pairs, "tags").?.array.len);
    try testing.expectEqualStrings("c", bson.get_pair(doc.pairs, "tags").?.array[2].string);

    try apply(&doc, &doc_of(&.{
        .{ .key = "$pull", .value = .{ .doc = &.{.{ .key = "tags", .value = .{ .string = "b" } }} } },
    }), .{});
    const tags = bson.get_pair(doc.pairs, "tags").?.array;
    try testing.expectEqual(@as(usize, 2), tags.len);
    try testing.expectEqualStrings("a", tags[0].string);
    try testing.expectEqualStrings("c", tags[1].string);

    try apply(&doc, &doc_of(&.{
        .{ .key = "$push", .value = .{ .doc = &.{.{ .key = "tags", .value = .{ .doc = &.{.{ .key = "$each", .value = .{ .array = &.{ .{ .string = "x" }, .{ .string = "y" } } } }} } }} } },
    }), .{});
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
    }), .{});
    const a = bson.get_pair(doc.pairs, "a").?;
    const b = bson.get_pair(a.doc, "b").?;
    try testing.expectEqual(@as(i64, 42), bson.get_pair(b.doc, "c").?.int32);
    // A numeric segment over a field that does not exist creates a *document*
    // keyed "1", not a two-element array. Measured on mongod 8.3.7; this test
    // asserted the array until the measurement, which is what an untested
    // guess looks like once something checks it.
    const arr = bson.get_pair(doc.pairs, "arr").?;
    try testing.expect(arr == .doc);
    try testing.expectEqualStrings("x", bson.get_pair(arr.doc, "1").?.string);

    try testing.expectError(error.ImmutableId, apply(&doc, &doc_of(&.{
        .{ .key = "$set", .value = .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 2 } }} } },
    }), .{}));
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
    }), .{});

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
    try apply(&doc, &doc_of(&.{}), .{});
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
    }), .{});
    try testing.expectEqual(@as(i64, 7), doc.pairs[0].value.int32);
    try testing.expectEqual(@as(i64, 2), bson.get_pair(doc.pairs, "b").?.int32);
    // And only once, not twice.
    try testing.expectEqual(@as(usize, 2), doc.pairs.len);

    // A different _id: refused.
    try testing.expectError(error.ImmutableId, apply(&doc, &doc_of(&.{
        .{ .key = "_id", .value = .{ .int32 = 8 } },
    }), .{}));

    // Equal across numeric types is the same _id, matching the canonical key
    // encoding the _id_ index descends on.
    try apply(&doc, &doc_of(&.{
        .{ .key = "_id", .value = .{ .double = 7.0 } },
        .{ .key = "c", .value = .{ .int32 = 3 } },
    }), .{});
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
    }), .{});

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

    // Starts with an operator, so operators are expected throughout -- and a
    // field that is not one is read as a modifier by that name, which is what
    // mongod calls it too ("Unknown modifier: plain").
    try testing.expectError(error.UnknownModifier, apply(&doc, &doc_of(&.{
        .{ .key = "$set", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} } },
        .{ .key = "plain", .value = .{ .int32 = 1 } },
    }), .{}));

    // Starts with data, so it is a replacement and an operator has no meaning.
    try testing.expectError(error.InvalidUpdate, apply(&doc, &doc_of(&.{
        .{ .key = "plain", .value = .{ .int32 = 1 } },
        .{ .key = "$set", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} } },
    }), .{}));
}

test "is_replacement decides on the first field only" {
    try testing.expect(is_replacement(&.{}));
    try testing.expect(is_replacement(&.{.{ .key = "a", .value = .{ .int32 = 1 } }}));
    try testing.expect(!is_replacement(&.{.{ .key = "$set", .value = .{ .doc = &.{} } }}));
    // An empty key cannot be an operator, so it reads as data -- and the
    // replacement path then stores it, which is what MongoDB does with it.
    try testing.expect(is_replacement(&.{.{ .key = "", .value = .{ .int32 = 1 } }}));
}

fn doc_with(gpa: std.mem.Allocator, pairs: []const bson.Pair) !bson.Document {
    var doc = bson.Document{ .arena = std.heap.ArenaAllocator.init(gpa), .pairs = &.{} };
    doc.pairs = try doc.arena.allocator().dupe(bson.Pair, pairs);
    return doc;
}

/// A document with one array field, rebuilt per case so a refusal can be
/// checked against untouched bytes.
fn array_doc(arena: std.mem.Allocator) !bson.Document {
    return doc_with(arena, &.{
        .{ .key = "y", .value = .{ .array = &.{
            .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 3 } }} },
            .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 1 } }} },
        } } },
    });
}

/// `$set` of one path, the shape most of the cases below need. Owns its two
/// pairs: a helper *returning* the document would hand back a slice of its own
/// dead frame.
const SetOne = struct {
    inner: [1]bson.Pair,
    outer: [1]bson.Pair = undefined,

    fn init(path: []const u8, value: bson.Value) SetOne {
        return .{ .inner = .{.{ .key = path, .value = value }} };
    }

    fn doc(self: *SetOne) bson.Document {
        self.outer = .{.{ .key = "$set", .value = .{ .doc = &self.inner } }};
        return doc_of(&self.outer);
    }
};

fn apply_set(
    doc: *bson.Document,
    path: []const u8,
    value: bson.Value,
    opts: Options,
) UpdateError!void {
    var u = SetOne.init(path, value);
    return apply(doc, &u.doc(), opts);
}

/// The `b` of `y[k]`, which is what most of these updates move.
fn y_b(doc: *const bson.Document, k: usize) !i32 {
    const y = doc.get("y") orelse return error.TestUnexpectedResult;
    if (y != .array or k >= y.array.len) return error.TestUnexpectedResult;
    const elem = y.array[k];
    if (elem != .doc) return error.TestUnexpectedResult;
    return (bson.get_pair(elem.doc, "b") orelse return error.TestUnexpectedResult).int32;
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

test "$[] writes every element of the array" {
    // The all-positional operator, which the pinned crud corpus does not
    // contain a single case of. Mutation check: make `spread`'s `.all` arm
    // stop after the first element and the second half goes red.
    var doc = try array_doc(testing.allocator);
    defer doc.arena.deinit();
    try apply_set(&doc, "y.$[].b", .{ .int32 = 9 }, .{});
    try testing.expectEqual(@as(i32, 9), try y_b(&doc, 0));
    try testing.expectEqual(@as(i32, 9), try y_b(&doc, 1));
}

test "every operator goes through a positional segment, not just $set" {
    // The destruction this replaced was below the operator, in the shared path
    // walk: `$inc` through `$[]` stored its operand instead of incrementing.
    // So the walk has to be below the operator too.
    var doc = try array_doc(testing.allocator);
    defer doc.arena.deinit();
    try apply(&doc, &doc_of(&.{
        .{ .key = "$inc", .value = .{ .doc = &.{.{ .key = "y.$[].b", .value = .{ .int32 = 10 } }} } },
    }), .{});
    try testing.expectEqual(@as(i32, 13), try y_b(&doc, 0));
    try testing.expectEqual(@as(i32, 11), try y_b(&doc, 1));

    // `$unset` through an element removes the field; `$unset` *of* an element
    // leaves a null in its place rather than shortening the array.
    try apply(&doc, &doc_of(&.{
        .{ .key = "$unset", .value = .{ .doc = &.{.{ .key = "y.$[].b", .value = .{ .string = "" } }} } },
    }), .{});
    try testing.expectEqual(@as(usize, 0), doc.get("y").?.array[0].doc.len);
    try apply(&doc, &doc_of(&.{
        .{ .key = "$unset", .value = .{ .doc = &.{.{ .key = "y.$[]", .value = .{ .string = "" } }} } },
    }), .{});
    try testing.expect(doc.get("y").?.array[0] == .null);
    try testing.expect(doc.get("y").?.array[1] == .null);
}

test "$[] over an empty array writes nothing at all" {
    // Zero concrete paths, so the operator never runs -- which is how the
    // document comes back byte-identical and the reply says modified 0.
    var doc = try doc_with(testing.allocator, &.{
        .{ .key = "y", .value = .{ .array = &.{} } },
    });
    defer doc.arena.deinit();
    try apply_set(&doc, "y.$[].b", .{ .int32 = 9 }, .{});
    try testing.expectEqual(@as(usize, 0), doc.get("y").?.array.len);
}

test "nested $[] is a cross product over both levels" {
    var doc = try doc_with(testing.allocator, &.{
        .{ .key = "y", .value = .{ .array = &.{
            .{ .doc = &.{.{ .key = "c", .value = .{ .array = &.{
                .{ .doc = &.{.{ .key = "d", .value = .{ .int32 = 1 } }} },
                .{ .doc = &.{.{ .key = "d", .value = .{ .int32 = 2 } }} },
            } } }} },
            .{ .doc = &.{.{ .key = "c", .value = .{ .array = &.{
                .{ .doc = &.{.{ .key = "d", .value = .{ .int32 = 3 } }} },
            } } }} },
        } } },
    });
    defer doc.arena.deinit();
    try apply_set(&doc, "y.$[].c.$[].d", .{ .int32 = 0 }, .{});
    const y = doc.get("y").?.array;
    for (y) |outer| {
        for (outer.doc[0].value.array) |inner| {
            try testing.expectEqual(@as(i32, 0), inner.doc[0].value.int32);
        }
    }
}

test "an array update addresses an array that is there, and refuses one that is not" {
    // The difference between a positional segment and a plain one: `$set` on
    // `a.b.c` creates what it needs, and this does not. Both refusals are code
    // 2 on mongod, with different text, so they are different errors here.
    var missing = try doc_with(testing.allocator, &.{.{ .key = "z", .value = .{ .int32 = 1 } }});
    defer missing.arena.deinit();
    var diag: Diagnostic = .{};
    try testing.expectError(
        error.ArrayPathRequired,
        apply_set(&missing, "y.$[].b", .{ .int32 = 9 }, .{ .diag = &diag }),
    );
    try testing.expectEqualStrings("y", diag.path);

    var scalar = try doc_with(testing.allocator, &.{.{ .key = "y", .value = .{ .int32 = 5 } }});
    defer scalar.arena.deinit();
    try testing.expectError(
        error.NotAnArrayPath,
        apply_set(&scalar, "y.$[].b", .{ .int32 = 9 }, .{ .diag = &diag }),
    );
    try testing.expectEqualStrings("y", diag.path);

    // Under a positional segment the refusal names the *resolved* prefix, so
    // it says which element was missing the array. mongod names the same one.
    var nested = try doc_with(testing.allocator, &.{
        .{ .key = "y", .value = .{ .array = &.{
            .{ .doc = &.{.{ .key = "c", .value = .{ .array = &.{} } }} },
            .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 2 } }} },
        } } },
    });
    defer nested.arena.deinit();
    try testing.expectError(
        error.ArrayPathRequired,
        apply_set(&nested, "y.$[].c.$[].d", .{ .int32 = 0 }, .{ .diag = &diag }),
    );
    try testing.expectEqualStrings("y.1.c", diag.path);
}

test "a scalar element with more path below it is PathNotViable" {
    // Mutation check: delete the `.literal` arm of `Walk.element` and this
    // update answers ok having replaced the `7` with `{b: 9}` -- a smaller
    // version of the destruction the whole walk exists to have stopped.
    var doc = try doc_with(testing.allocator, &.{
        .{ .key = "y", .value = .{ .array = &.{
            .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 1 } }} },
            .{ .int32 = 7 },
        } } },
    });
    defer doc.arena.deinit();
    try testing.expectError(
        error.PathNotViable,
        apply_set(&doc, "y.$[].b", .{ .int32 = 9 }, .{}),
    );
    // And the first element, which the walk had already resolved, is untouched
    // too: the refusal is taken during resolution, before any write.
    try testing.expectEqual(@as(i32, 1), try y_b(&doc, 0));
    try testing.expect(doc.get("y").?.array[1] == .int32);
}

test "$[<identifier>] writes only the elements its array filter selects" {
    var doc = try array_doc(testing.allocator);
    defer doc.arena.deinit();
    var filters = [_]ArrayFilter{
        .{ .pairs = &.{.{ .key = "i.b", .value = .{ .int32 = 3 } }} },
    };
    try apply_set(&doc, "y.$[i].b", .{ .int32 = 2 }, .{ .array_filters = &filters });
    try testing.expectEqual(@as(i32, 2), try y_b(&doc, 0));
    try testing.expectEqual(@as(i32, 1), try y_b(&doc, 1));
    try testing.expect(filters[0].used);

    // The identifier as the leaf replaces the whole element, and a filter on
    // the identifier itself is how an array of scalars is addressed.
    var scalars = try doc_with(testing.allocator, &.{
        .{ .key = "y", .value = .{ .array = &.{ .{ .int32 = 1 }, .{ .int32 = 2 }, .{ .int32 = 3 }, .{ .int32 = 2 } } } },
    });
    defer scalars.arena.deinit();
    var by_value = [_]ArrayFilter{
        .{ .pairs = &.{.{ .key = "i", .value = .{ .int32 = 2 } }} },
    };
    try apply_set(&scalars, "y.$[i]", .{ .int32 = 9 }, .{ .array_filters = &by_value });
    const y = scalars.get("y").?.array;
    try testing.expectEqual(@as(i32, 1), y[0].int32);
    try testing.expectEqual(@as(i32, 9), y[1].int32);
    try testing.expectEqual(@as(i32, 3), y[2].int32);
    try testing.expectEqual(@as(i32, 9), y[3].int32);
}

test "an array filter that selects nothing leaves the document alone" {
    // Not an error: matched, modified nothing. The reply's `modifiedCount` is
    // the only place this shows, which is why the corpus records outcomes.
    var doc = try array_doc(testing.allocator);
    defer doc.arena.deinit();
    var filters = [_]ArrayFilter{
        .{ .pairs = &.{.{ .key = "i.b", .value = .{ .int32 = 4 } }} },
    };
    try apply_set(&doc, "y.$[i].b", .{ .int32 = 2 }, .{ .array_filters = &filters });
    try expect_y_untouched(&doc);
}

test "an identifier and its array filter each refuse the other's absence" {
    var doc = try array_doc(testing.allocator);
    defer doc.arena.deinit();
    var diag: Diagnostic = .{};

    // A path naming an identifier nothing binds.
    var one = [_]ArrayFilter{.{ .pairs = &.{.{ .key = "i.b", .value = .{ .int32 = 3 } }} }};
    try testing.expectError(
        error.NoArrayFilter,
        apply_set(&doc, "y.$[k].b", .{ .int32 = 2 }, .{ .array_filters = &one, .diag = &diag }),
    );
    try testing.expectEqualStrings("k", diag.segment);
    try testing.expectEqualStrings("y.$[k].b", diag.path);

    // A filter no path names. Mutation check: drop the `used` loop at the end
    // of `validate` and this goes green -- and a misspelt identifier on the
    // filter side becomes a silent no-op update.
    var unused = [_]ArrayFilter{.{ .pairs = &.{.{ .key = "i.b", .value = .{ .int32 = 3 } }} }};
    try testing.expectError(
        error.UnusedArrayFilter,
        apply_set(&doc, "y.b", .{ .int32 = 2 }, .{ .array_filters = &unused, .diag = &diag }),
    );
    try testing.expectEqualStrings("i", diag.segment);
    try expect_y_untouched(&doc);
}

test "an array filter names exactly one identifier, spelled the one legal way" {
    var doc = try array_doc(testing.allocator);
    defer doc.arena.deinit();
    var diag: Diagnostic = .{};

    var empty = [_]ArrayFilter{.{ .pairs = &.{} }};
    try testing.expectError(
        error.EmptyArrayFilter,
        apply_set(&doc, "y.$[i].b", .{ .int32 = 2 }, .{ .array_filters = &empty }),
    );

    var two = [_]ArrayFilter{.{ .pairs = &.{
        .{ .key = "i.b", .value = .{ .int32 = 3 } },
        .{ .key = "j.b", .value = .{ .int32 = 1 } },
    } }};
    try testing.expectError(
        error.MultipleArrayFilterIdentifiers,
        apply_set(&doc, "y.$[i].b", .{ .int32 = 2 }, .{ .array_filters = &two, .diag = &diag }),
    );
    try testing.expectEqualStrings("i", diag.segment);
    try testing.expectEqualStrings("j", diag.other);

    var dup = [_]ArrayFilter{
        .{ .pairs = &.{.{ .key = "i.b", .value = .{ .int32 = 3 } }} },
        .{ .pairs = &.{.{ .key = "i.b", .value = .{ .int32 = 1 } }} },
    };
    try testing.expectError(
        error.DuplicateArrayFilter,
        apply_set(&doc, "y.$[i].b", .{ .int32 = 2 }, .{ .array_filters = &dup }),
    );

    // Two fields naming the *same* identifier are one predicate, not two
    // identifiers -- measured, and the reason the check is on the name rather
    // than on the count of fields.
    var same = [_]ArrayFilter{.{ .pairs = &.{
        .{ .key = "i.b", .value = .{ .int32 = 3 } },
        .{ .key = "i.c", .value = .{ .int32 = 1 } },
    } }};
    try apply_set(&doc, "y.$[i].b", .{ .int32 = 2 }, .{ .array_filters = &same });
    try expect_y_untouched(&doc); // no element has both, so nothing moved

    for ([_][]const u8{ "1x", "Ab", "a_b" }) |bad| {
        var f = [_]ArrayFilter{.{ .pairs = &.{.{ .key = bad, .value = .{ .int32 = 3 } }} }};
        try testing.expectError(
            error.BadArrayFilterIdentifier,
            apply_set(&doc, "y.$[i].b", .{ .int32 = 2 }, .{ .array_filters = &f, .diag = &diag }),
        );
        try testing.expectEqualStrings(bad, diag.segment);
    }
}

test "an array filter's identifier is found inside a logical operator" {
    // An array filter is a query, and a query's top level may hold `$and`,
    // `$or` and `$nor`. This file read the identifier off top-level field
    // names only, so every one of these was refused as a bad identifier --
    // where mongod descends and finds the `i` written inside the branch.
    //
    // Mutation check: classify the three as unknown operators and both halves
    // go red, the write and the selection alike.
    var doc = try array_doc(testing.allocator);
    defer doc.arena.deinit();
    var wrapped = [_]ArrayFilter{.{ .pairs = &.{.{ .key = "$or", .value = .{ .array = &.{
        .{ .doc = &.{.{ .key = "i.b", .value = .{ .int32 = 3 } }} },
    } } }} }};
    try apply_set(&doc, "y.$[i].b", .{ .int32 = 2 }, .{ .array_filters = &wrapped });
    const y = doc.get("y").?.array;
    // Only the element the branch selected moved.
    try testing.expectEqual(@as(i32, 2), y[0].doc[0].value.int32);
    try testing.expectEqual(@as(i32, 1), y[1].doc[0].value.int32);
}

test "a logical operator in an array filter is refused the way mongod refuses it" {
    var doc = try array_doc(testing.allocator);
    defer doc.arena.deinit();
    var diag: Diagnostic = .{};
    const branch = bson.Value{ .doc = &.{.{ .key = "i.b", .value = .{ .int32 = 3 } }} };
    const cases = [_]struct { want: anyerror, pairs: []const bson.Pair }{
        // Two identifiers, one of them inside a branch: the same refusal a flat
        // filter naming two would get.
        .{ .want = error.MultipleArrayFilterIdentifiers, .pairs = &.{
            .{ .key = "$or", .value = .{ .array = &.{
                branch,
                .{ .doc = &.{.{ .key = "j.b", .value = .{ .int32 = 7 } }} },
            } } },
        } },
        // A branch that names nothing leaves the whole filter binding nothing.
        .{ .want = error.EmptyArrayFilter, .pairs = &.{
            .{ .key = "$or", .value = .{ .array = &.{.{ .doc = &.{} }} } },
        } },
        .{ .want = error.ArrayFilterOperandNotArray, .pairs = &.{
            .{ .key = "$and", .value = branch },
        } },
        .{ .want = error.ArrayFilterOperandEmpty, .pairs = &.{
            .{ .key = "$and", .value = .{ .array = &.{} } },
        } },
        .{ .want = error.ArrayFilterBranchNotDocument, .pairs = &.{
            .{ .key = "$nor", .value = .{ .array = &.{.{ .int32 = 5 }} } },
        } },
        .{ .want = error.UnknownArrayFilterOperator, .pairs = &.{
            .{ .key = "$bogus", .value = .{ .int32 = 1 } },
        } },
        .{ .want = error.ArrayFilterOperatorNotAllowed, .pairs = &.{
            .{ .key = "$where", .value = .{ .string = "true" } },
        } },
        // `$comment` carries no identifier, so a filter holding only it binds
        // nothing -- which is mongod's answer, measured.
        .{ .want = error.EmptyArrayFilter, .pairs = &.{
            .{ .key = "$comment", .value = .{ .string = "x" } },
        } },
    };
    for (cases) |case| {
        var f = [_]ArrayFilter{.{ .pairs = case.pairs }};
        try testing.expectError(case.want, apply_set(
            &doc,
            "y.$[i].b",
            .{ .int32 = 2 },
            .{ .array_filters = &f, .diag = &diag },
        ));
    }
    try expect_y_untouched(&doc);
}

test "$ writes the one element the query matched" {
    // The operator that needs something the document alone does not hold.
    var doc = try doc_with(testing.allocator, &.{
        .{ .key = "y", .value = .{ .array = &.{
            .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 1 } }} },
            .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 1 } }} },
            .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 2 } }} },
        } } },
    });
    defer doc.arena.deinit();
    // Two elements qualify and only the first is written. Mutation check: make
    // `first_match` return the last index instead and this goes red both ways.
    try apply_set(&doc, "y.$.b", .{ .int32 = 7 }, .{
        .query = &.{.{ .key = "y.b", .value = .{ .int32 = 1 } }},
    });
    try testing.expectEqual(@as(i32, 7), try y_b(&doc, 0));
    try testing.expectEqual(@as(i32, 1), try y_b(&doc, 1));
    try testing.expectEqual(@as(i32, 2), try y_b(&doc, 2));
}

test "$ takes the element from a predicate on any field of it, including an operator" {
    var doc = try array_doc(testing.allocator);
    defer doc.arena.deinit();
    // `{y.b: {$lt: 2}}` matches the second element, not the first.
    try apply_set(&doc, "y.$.b", .{ .int32 = 7 }, .{
        .query = &.{.{ .key = "y.b", .value = .{ .doc = &.{
            .{ .key = "$lt", .value = .{ .int32 = 2 } },
        } } }},
    });
    try testing.expectEqual(@as(i32, 3), try y_b(&doc, 0));
    try testing.expectEqual(@as(i32, 7), try y_b(&doc, 1));

    // `$elemMatch` names the element directly, and is the one predicate shape
    // that is matched against the element rather than through a wrapper.
    var em = try array_doc(testing.allocator);
    defer em.arena.deinit();
    try apply_set(&em, "y.$.b", .{ .int32 = 7 }, .{
        .query = &.{.{ .key = "y", .value = .{ .doc = &.{
            .{ .key = "$elemMatch", .value = .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 1 } }} } },
        } } }},
    });
    try testing.expectEqual(@as(i32, 3), try y_b(&em, 0));
    try testing.expectEqual(@as(i32, 7), try y_b(&em, 1));
}

test "$ with no predicate on the array is refused, and writes nothing" {
    // The query matched the document by `_id`, so nothing recorded which
    // element `$` meant. mongod refuses this, and the document is what makes
    // that the only safe answer: any element would be a guess.
    var doc = try array_doc(testing.allocator);
    defer doc.arena.deinit();
    try testing.expectError(error.NoPositionalMatch, apply_set(&doc, "y.$.b", .{ .int32 = 7 }, .{
        .query = &.{.{ .key = "_id", .value = .{ .int32 = 1 } }},
    }));
    try expect_y_untouched(&doc);

    // And with no query at all -- the upsert path, where the document being
    // built never matched anything.
    try testing.expectError(
        error.NoPositionalMatch,
        apply_set(&doc, "y.$.b", .{ .int32 = 7 }, .{}),
    );
    try expect_y_untouched(&doc);
}

test "a positional segment is refused in first position, and $ twice in one path" {
    var doc = try array_doc(testing.allocator);
    defer doc.arena.deinit();
    var diag: Diagnostic = .{};
    for ([_][]const u8{ "$", "$[]", "$[i]" }) |path| {
        try testing.expectError(
            error.PositionalFirst,
            apply_set(&doc, path, .{ .int32 = 2 }, .{ .diag = &diag }),
        );
        try testing.expectEqualStrings(path, diag.segment);
    }
    // Two `$` cannot both be resolved: the query records one matched element
    // per document, not one per level.
    try testing.expectError(
        error.TooManyPositional,
        apply_set(&doc, "y.$.c.$.d", .{ .int32 = 0 }, .{ .diag = &diag }),
    );
    try testing.expectEqualStrings("y.$.c.$.d", diag.path);
    try expect_y_untouched(&doc);
}

test "$rename refuses a positional path on either end" {
    // A rename moves a field; a positional path names an element. mongod
    // refuses both ends with its own message for each, and the destination is
    // the *value* of the pair, which is the end easiest to forget.
    var doc = try array_doc(testing.allocator);
    defer doc.arena.deinit();
    var diag: Diagnostic = .{};
    try testing.expectError(error.RenameDynamicSource, apply(&doc, &doc_of(&.{
        .{ .key = "$rename", .value = .{ .doc = &.{
            .{ .key = "y.$[].b", .value = .{ .string = "z" } },
        } } },
    }), .{ .diag = &diag }));
    try testing.expectEqualStrings("y.$[].b", diag.path);

    try testing.expectError(error.RenameDynamicDestination, apply(&doc, &doc_of(&.{
        .{ .key = "$rename", .value = .{ .doc = &.{
            .{ .key = "y", .value = .{ .string = "z.$[i]" } },
        } } },
    }), .{ .diag = &diag }));
    try testing.expectEqualStrings("z.$[i]", diag.path);
    try expect_y_untouched(&doc);
}

test "nothing in the update is applied when one of its paths is refused" {
    // The static half of the refusal is taken before the first write, so the
    // good path in this update does not land either. Mutation check: move the
    // `validate` call inside the operator loop and `ok` appears.
    var doc = try array_doc(testing.allocator);
    defer doc.arena.deinit();
    try testing.expectError(error.NoArrayFilter, apply(&doc, &doc_of(&.{
        .{ .key = "$set", .value = .{ .doc = &.{
            .{ .key = "ok", .value = .{ .int32 = 1 } },
            .{ .key = "y.$[i].b", .value = .{ .int32 = 2 } },
        } } },
    }), .{}));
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
        }), .{ .diag = &diag }));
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
    }), .{});
    const y = doc.get("y").?;
    try testing.expectEqual(@as(usize, 4), y.array.len);
    try testing.expectEqual(@as(i32, 7), y.array[0].doc[0].value.int32);
    try testing.expect(y.array[2] == .null);
    try testing.expectEqual(@as(i32, 8), y.array[3].doc[0].value.int32);
}

test "a path creates documents, and a numeric segment does not make an array" {
    // Measured on mongod 8.3.7: `$set: {"z.0.b": 1}` on a document with no `z`
    // writes `{z: {"0": {b: 1}}}`. Nothing in an update path brings an array
    // into being -- a path only ever descends into one already there.
    //
    // Mutation check: build an array whenever the segment parses as an index,
    // which is what this file did, and both halves go red.
    var doc = try doc_with(testing.allocator, &.{.{ .key = "_id", .value = .{ .int32 = 1 } }});
    defer doc.arena.deinit();
    try apply(&doc, &doc_of(&.{
        .{ .key = "$set", .value = .{ .doc = &.{
            .{ .key = "z.0.b", .value = .{ .int32 = 1 } },
            .{ .key = "w.2", .value = .{ .int32 = 5 } },
        } } },
    }), .{});
    const z = doc.get("z").?;
    try testing.expect(z == .doc);
    try testing.expectEqual(@as(i32, 1), bson.get_pair(z.doc[0].value.doc, "b").?.int32);
    const w = doc.get("w").?;
    try testing.expect(w == .doc);
    try testing.expectEqualStrings("2", w.doc[0].key);
}

test "a path descends through documents and arrays, and through nothing else" {
    // The other half of the same walk. A scalar with more path below it is
    // PathNotViable wherever it sits -- a document's field, an array's
    // element, at any depth -- and the document is left alone. This file
    // replaced whatever it found with a document and answered ok: 1.
    //
    // Mutation check: restore that branch and every case here goes red.
    const cases = [_]struct { doc: []const bson.Pair, path: []const u8 }{
        .{ .doc = &.{.{ .key = "y", .value = .{ .int32 = 7 } }}, .path = "y.b" },
        .{ .doc = &.{.{ .key = "y", .value = .null }}, .path = "y.b" },
        .{ .doc = &.{.{ .key = "y", .value = .{ .int32 = 7 } }}, .path = "y.b.c" },
        .{ .doc = &.{.{ .key = "y", .value = .{ .doc = &.{
            .{ .key = "a", .value = .{ .int32 = 7 } },
        } } }}, .path = "y.a.b" },
        .{ .doc = &.{.{ .key = "y", .value = .{ .array = &.{.null} } }}, .path = "y.0.b" },
        .{ .doc = &.{.{ .key = "y", .value = .{ .array = &.{.{ .string = "ab" }} } }}, .path = "y.0.1" },
        .{ .doc = &.{.{ .key = "y", .value = .{ .array = &.{
            .{ .array = &.{ .{ .int32 = 1 }, .{ .int32 = 2 } } },
        } } }}, .path = "y.0.b" },
    };
    for (cases) |case| {
        var doc = try doc_with(testing.allocator, case.doc);
        defer doc.arena.deinit();
        var diag: Diagnostic = .{};
        try testing.expectError(error.PathNotViable, apply(&doc, &doc_of(&.{
            .{ .key = "$set", .value = .{ .doc = &.{
                .{ .key = case.path, .value = .{ .int32 = 9 } },
            } } },
        }), .{ .diag = &diag }));
        // The refusal names what was in the way, which is the whole of the
        // message a client reads.
        try testing.expect(diag.other.len > 0);
    }
}

test "an array inside an array is indexed, not replaced" {
    // `y.0.1` on `y: [[1, 2]]` writes the inner array's element 1. This file
    // turned the inner array into `{1: 9}` -- the same silent destruction as
    // the scalar case, one level down.
    var doc = try doc_with(testing.allocator, &.{
        .{ .key = "y", .value = .{ .array = &.{
            .{ .array = &.{ .{ .int32 = 1 }, .{ .int32 = 2 } } },
        } } },
    });
    defer doc.arena.deinit();
    try apply(&doc, &doc_of(&.{
        .{ .key = "$set", .value = .{ .doc = &.{
            .{ .key = "y.0.1", .value = .{ .int32 = 9 } },
            .{ .key = "y.0.3", .value = .{ .int32 = 8 } },
        } } },
    }), .{});
    const inner = doc.get("y").?.array[0];
    try testing.expect(inner == .array);
    try testing.expectEqual(@as(usize, 4), inner.array.len);
    try testing.expectEqual(@as(i32, 1), inner.array[0].int32);
    try testing.expectEqual(@as(i32, 9), inner.array[1].int32);
    try testing.expect(inner.array[2] == .null);
    try testing.expectEqual(@as(i32, 8), inner.array[3].int32);
}

test "a replacement is not a path, so it is not refused" {
    // The one case out of seventeen where this server already agreed with
    // mongod: `arrayFilters` alongside a replacement is ignored by both, and
    // a replacement field named like a path is data, not a path.
    var doc = try array_doc(testing.allocator);
    defer doc.arena.deinit();
    try apply(&doc, &doc_of(&.{
        .{ .key = "z", .value = .{ .int32 = 1 } },
    }), .{});
    try testing.expect(doc.get("y") == null);
    try testing.expectEqual(@as(i32, 1), doc.get("z").?.int32);
}

test "$mul multiplies, and starts a missing field from zero" {
    // The measured surprise: `{$mul: {gone: 5}}` writes 0, not 5. Mutation
    // check: start `op_arith` from `.{ .int32 = 1 }` for `.mul` and the second
    // half goes red -- which is the reading anyone would reach for.
    var doc = try doc_with(testing.allocator, &.{
        .{ .key = "a", .value = .{ .int32 = 5 } },
        .{ .key = "d", .value = .{ .double = 2.5 } },
    });
    defer doc.arena.deinit();
    try apply(&doc, &doc_of(&.{
        .{ .key = "$mul", .value = .{ .doc = &.{
            .{ .key = "a", .value = .{ .int32 = 2 } },
            .{ .key = "d", .value = .{ .int32 = 2 } },
            .{ .key = "gone", .value = .{ .int32 = 5 } },
        } } },
    }), .{});
    try testing.expectEqual(@as(i32, 10), doc.get("a").?.int32);
    try testing.expectEqual(@as(f64, 5.0), doc.get("d").?.double);
    try testing.expectEqual(@as(i32, 0), doc.get("gone").?.int32);
}

test "$mul widens an int32 product that does not fit" {
    var doc = try doc_with(testing.allocator, &.{
        .{ .key = "a", .value = .{ .int32 = 2000000000 } },
    });
    defer doc.arena.deinit();
    try apply(&doc, &doc_of(&.{
        .{ .key = "$mul", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 2 } }} } },
    }), .{});
    try testing.expectEqual(@as(i64, 4000000000), doc.get("a").?.int64);
}

test "$inc and $mul refuse a non-number, on either side" {
    // TypeMismatch, not the BadValue the rest of a bad update answers, and the
    // field and the operand are different sentences on mongod -- so they are
    // different errors here.
    var doc = try doc_with(testing.allocator, &.{
        .{ .key = "a", .value = .{ .int32 = 5 } },
        .{ .key = "s", .value = .{ .string = "b" } },
    });
    defer doc.arena.deinit();
    var diag: Diagnostic = .{};
    for ([_][]const u8{ "$inc", "$mul" }) |op| {
        try testing.expectError(error.NotNumericField, apply(&doc, &doc_of(&.{
            .{ .key = op, .value = .{ .doc = &.{.{ .key = "s", .value = .{ .int32 = 2 } }} } },
        }), .{ .diag = &diag }));
        try testing.expectEqualStrings("string", diag.other);
        try testing.expectError(error.NotNumericOperand, apply(&doc, &doc_of(&.{
            .{ .key = op, .value = .{ .doc = &.{.{ .key = "a", .value = .{ .string = "x" } }} } },
        }), .{ .diag = &diag }));
        try testing.expectEqualStrings(op, diag.segment);
    }
    // Neither refusal wrote anything.
    try testing.expectEqual(@as(i32, 5), doc.get("a").?.int32);
    try testing.expectEqualStrings("b", doc.get("s").?.string);
}

test "$min and $max compare in BSON order, not numerically" {
    // The load-bearing case: `s` holds a string and the operand is a number,
    // and there is still a defined answer because a number ranks below a
    // string. Mutation check: make `op_extremum` require both to be numbers
    // and the two `s` rows go red.
    var doc = try doc_with(testing.allocator, &.{
        .{ .key = "a", .value = .{ .int32 = 5 } },
        .{ .key = "s", .value = .{ .string = "b" } },
        .{ .key = "n", .value = .null },
    });
    defer doc.arena.deinit();
    try apply(&doc, &doc_of(&.{
        .{
            .key = "$min",
            .value = .{
                .doc = &.{
                    .{ .key = "a", .value = .{ .int32 = 7 } }, // higher: not written
                    .{ .key = "s", .value = .{ .int32 = 5 } }, // a number is below a string
                    .{ .key = "gone", .value = .{ .int32 = 7 } }, // absent: always written
                },
            },
        },
    }), .{});
    try testing.expectEqual(@as(i32, 5), doc.get("a").?.int32);
    try testing.expectEqual(@as(i32, 5), doc.get("s").?.int32);
    try testing.expectEqual(@as(i32, 7), doc.get("gone").?.int32);

    try apply(&doc, &doc_of(&.{
        .{
            .key = "$max",
            .value = .{
                .doc = &.{
                    .{ .key = "a", .value = .{ .int32 = 3 } }, // lower: not written
                    .{ .key = "n", .value = .{ .int32 = 1 } }, // a number is above null
                },
            },
        },
    }), .{});
    try testing.expectEqual(@as(i32, 5), doc.get("a").?.int32);
    try testing.expectEqual(@as(i32, 1), doc.get("n").?.int32);
}

test "$min treats an int and an equal double as the same value" {
    // Equal is not less, so nothing is written and the stored type survives.
    var doc = try doc_with(testing.allocator, &.{.{ .key = "a", .value = .{ .int32 = 5 } }});
    defer doc.arena.deinit();
    try apply(&doc, &doc_of(&.{
        .{ .key = "$min", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .double = 5.0 } }} } },
    }), .{});
    try testing.expect(doc.get("a").? == .int32);
}

test "$mul reaches every element a positional segment names" {
    var doc = try doc_with(testing.allocator, &.{
        .{ .key = "t", .value = .{ .array = &.{
            .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 2 } }} },
            .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 3 } }} },
        } } },
    });
    defer doc.arena.deinit();
    try apply(&doc, &doc_of(&.{
        .{ .key = "$mul", .value = .{ .doc = &.{.{ .key = "t.$[].a", .value = .{ .int32 = 10 } }} } },
    }), .{});
    const t = doc.get("t").?.array;
    try testing.expectEqual(@as(i32, 20), t[0].doc[0].value.int32);
    try testing.expectEqual(@as(i32, 30), t[1].doc[0].value.int32);
}

test "$addToSet appends only what the array does not hold" {
    var doc = try doc_with(testing.allocator, &.{
        .{ .key = "t", .value = .{ .array = &.{ .{ .int32 = 1 }, .{ .int32 = 2 } } } },
    });
    defer doc.arena.deinit();
    try apply(&doc, &doc_of(&.{
        .{ .key = "$addToSet", .value = .{ .doc = &.{
            .{ .key = "t", .value = .{ .doc = &.{
                .{ .key = "$each", .value = .{ .array = &.{ .{ .int32 = 2 }, .{ .int32 = 3 }, .{ .int32 = 3 } } } },
            } } },
            .{ .key = "gone", .value = .{ .int32 = 1 } },
        } } },
    }), .{});
    // 2 is already there, and the two 3s in one `$each` are one value: the
    // candidates are checked against the array *as it grows*.
    const t = doc.get("t").?.array;
    try testing.expectEqual(@as(usize, 3), t.len);
    try testing.expectEqual(@as(i32, 3), t[2].int32);
    // An absent field becomes a one-element array rather than an error.
    try testing.expectEqual(@as(usize, 1), doc.get("gone").?.array.len);
}

test "$addToSet identity is BSON equality, field order included" {
    // Two rows, opposite answers, one comparator. Mutation check: compare with
    // anything that ignores key order and the second half goes red -- mongod
    // stores both spellings of the same document.
    var doc = try doc_with(testing.allocator, &.{
        .{ .key = "n", .value = .{ .array = &.{.{ .int32 = 2 }} } },
        .{ .key = "d", .value = .{ .array = &.{.{ .doc = &.{
            .{ .key = "a", .value = .{ .int32 = 1 } },
            .{ .key = "b", .value = .{ .int32 = 2 } },
        } }} } },
    });
    defer doc.arena.deinit();
    try apply(&doc, &doc_of(&.{
        .{
            .key = "$addToSet",
            .value = .{
                .doc = &.{
                    // An int32 2 and a double 2.0 are one value.
                    .{ .key = "n", .value = .{ .double = 2.0 } },
                    // The same fields in the other order are two.
                    .{ .key = "d", .value = .{ .doc = &.{
                        .{ .key = "b", .value = .{ .int32 = 2 } },
                        .{ .key = "a", .value = .{ .int32 = 1 } },
                    } } },
                },
            },
        },
    }), .{});
    try testing.expectEqual(@as(usize, 1), doc.get("n").?.array.len);
    try testing.expectEqual(@as(usize, 2), doc.get("d").?.array.len);
}

test "$pop takes one element off an end, and is quiet when there is none" {
    var doc = try doc_with(testing.allocator, &.{
        .{ .key = "a", .value = .{ .array = &.{ .{ .int32 = 1 }, .{ .int32 = 2 }, .{ .int32 = 3 } } } },
        .{ .key = "b", .value = .{ .array = &.{ .{ .int32 = 1 }, .{ .int32 = 2 } } } },
        .{ .key = "e", .value = .{ .array = &.{} } },
    });
    defer doc.arena.deinit();
    try apply(&doc, &doc_of(&.{
        .{
            .key = "$pop",
            .value = .{
                .doc = &.{
                    .{ .key = "a", .value = .{ .int32 = 1 } }, // the last
                    .{ .key = "b", .value = .{ .double = -1.0 } }, // the first, and -1.0 is -1
                    .{ .key = "e", .value = .{ .int32 = 1 } }, // empty: no-op
                    .{ .key = "gone", .value = .{ .int32 = 1 } }, // absent: no-op
                },
            },
        },
    }), .{});
    try testing.expectEqual(@as(usize, 2), doc.get("a").?.array.len);
    try testing.expectEqual(@as(i32, 2), doc.get("a").?.array[1].int32);
    try testing.expectEqual(@as(usize, 1), doc.get("b").?.array.len);
    try testing.expectEqual(@as(i32, 2), doc.get("b").?.array[0].int32);
    try testing.expectEqual(@as(usize, 0), doc.get("e").?.array.len);
    try testing.expect(doc.get("gone") == null);
}

test "$pop refuses an argument that is not one of its two values" {
    var doc = try doc_with(testing.allocator, &.{
        .{ .key = "t", .value = .{ .array = &.{.{ .int32 = 1 }} } },
    });
    defer doc.arena.deinit();
    for ([_]bson.Value{ .{ .int32 = 2 }, .{ .int32 = 0 }, .{ .string = "x" } }) |bad| {
        try testing.expectError(error.BadPopArgument, apply(&doc, &doc_of(&.{
            .{ .key = "$pop", .value = .{ .doc = &.{.{ .key = "t", .value = bad }} } },
        }), .{}));
    }
    try testing.expectEqual(@as(usize, 1), doc.get("t").?.array.len);
}

test "$pullAll removes values, where $pull removes matches" {
    // The whole difference between the two, in one document: `{a: 1}` as a
    // `$pull` argument is a predicate and as a `$pullAll` element is a value.
    // Mutation check: route `$pullAll` through `pull_matches` and the second
    // half goes red -- `{a: 1, b: 2}` would be pulled by a predicate too.
    var doc = try doc_with(testing.allocator, &.{
        .{ .key = "n", .value = .{ .array = &.{
            .{ .int32 = 1 }, .{ .int32 = 2 }, .{ .int32 = 3 }, .{ .int32 = 2 },
        } } },
        .{ .key = "d", .value = .{ .array = &.{
            .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} },
            .{ .doc = &.{
                .{ .key = "a", .value = .{ .int32 = 1 } },
                .{ .key = "b", .value = .{ .int32 = 2 } },
            } },
        } } },
    });
    defer doc.arena.deinit();
    try apply(&doc, &doc_of(&.{
        .{ .key = "$pullAll", .value = .{ .doc = &.{
            .{ .key = "n", .value = .{ .array = &.{.{ .int32 = 2 }} } },
            .{ .key = "d", .value = .{ .array = &.{
                .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} },
            } } },
            .{ .key = "gone", .value = .{ .array = &.{.{ .int32 = 1 }} } },
        } } },
    }), .{});
    try testing.expectEqual(@as(usize, 2), doc.get("n").?.array.len);
    // Only the element that *is* `{a: 1}` went; the one that merely matches
    // that predicate stayed.
    try testing.expectEqual(@as(usize, 1), doc.get("d").?.array.len);
    try testing.expectEqual(@as(usize, 2), doc.get("d").?.array[0].doc.len);
    try testing.expect(doc.get("gone") == null);
}

test "the array operators refuse a field that is not an array" {
    var doc = try doc_with(testing.allocator, &.{.{ .key = "t", .value = .{ .int32 = 5 } }});
    defer doc.arena.deinit();
    try testing.expectError(error.NotAnArrayField, apply(&doc, &doc_of(&.{
        .{ .key = "$addToSet", .value = .{ .doc = &.{.{ .key = "t", .value = .{ .int32 = 1 } }} } },
    }), .{}));
    try testing.expectError(error.NotAnArrayPathElement, apply(&doc, &doc_of(&.{
        .{ .key = "$pop", .value = .{ .doc = &.{.{ .key = "t", .value = .{ .int32 = 1 } }} } },
    }), .{}));
    try testing.expectError(error.NotAnArrayField, apply(&doc, &doc_of(&.{
        .{ .key = "$pullAll", .value = .{ .doc = &.{.{ .key = "t", .value = .{ .array = &.{.{ .int32 = 1 }} } }} } },
    }), .{}));
    try testing.expectError(error.PullAllNeedsArray, apply(&doc, &doc_of(&.{
        .{ .key = "$pullAll", .value = .{ .doc = &.{.{ .key = "t", .value = .{ .int32 = 1 } }} } },
    }), .{}));
    try testing.expectEqual(@as(i32, 5), doc.get("t").?.int32);
}

test "$push applies its modifiers in mongod's order: position, sort, slice" {
    // The order is the whole of it. `$sort` runs over the array *after* the
    // new elements are in it, and `$slice` runs last, over the sorted result.
    var doc = try doc_with(testing.allocator, &.{
        .{ .key = "t", .value = .{ .array = &.{ .{ .int32 = 3 }, .{ .int32 = 1 } } } },
    });
    defer doc.arena.deinit();
    try apply(&doc, &doc_of(&.{
        .{ .key = "$push", .value = .{ .doc = &.{.{ .key = "t", .value = .{ .doc = &.{
            .{ .key = "$each", .value = .{ .array = &.{.{ .int32 = 2 }} } },
            .{ .key = "$sort", .value = .{ .int32 = 1 } },
            .{ .key = "$slice", .value = .{ .int32 = 2 } },
        } } }} } },
    }), .{});
    const t = doc.get("t").?.array;
    try testing.expectEqual(@as(usize, 2), t.len);
    try testing.expectEqual(@as(i32, 1), t[0].int32);
    try testing.expectEqual(@as(i32, 2), t[1].int32);
}

test "$slice keeps the first n, or with a negative n the last" {
    // Mutation check: keep the first `-n` elements for a negative slice and
    // the second half goes red. It is the half a capped log depends on.
    const cases = [_]struct { n: i32, want: [3]i32, len: usize }{
        .{ .n = 3, .want = .{ 1, 2, 3 }, .len = 3 },
        .{ .n = -3, .want = .{ 2, 3, 4 }, .len = 3 },
        .{ .n = 0, .want = .{ 0, 0, 0 }, .len = 0 },
        .{ .n = 10, .want = .{ 1, 2, 3 }, .len = 4 },
    };
    for (cases) |c| {
        var doc = try doc_with(testing.allocator, &.{
            .{ .key = "t", .value = .{ .array = &.{ .{ .int32 = 1 }, .{ .int32 = 2 } } } },
        });
        defer doc.arena.deinit();
        const spec = [2]bson.Pair{
            .{ .key = "$each", .value = .{ .array = &.{ .{ .int32 = 3 }, .{ .int32 = 4 } } } },
            .{ .key = "$slice", .value = .{ .int32 = c.n } },
        };
        const arg = [1]bson.Pair{.{ .key = "t", .value = .{ .doc = &spec } }};
        try apply(&doc, &doc_of(&.{.{ .key = "$push", .value = .{ .doc = &arg } }}), .{});
        const t = doc.get("t").?.array;
        try testing.expectEqual(c.len, t.len);
        for (t, 0..) |v, i| {
            if (i < 3) try testing.expectEqual(c.want[i], v.int32);
        }
    }
}

test "$position inserts where it says, counting back from the end when negative" {
    const cases = [_]struct { pos: i32, want: [3]i32 }{
        .{ .pos = 0, .want = .{ 9, 1, 2 } },
        .{ .pos = 1, .want = .{ 1, 9, 2 } },
        .{ .pos = 99, .want = .{ 1, 2, 9 } },
        .{ .pos = -1, .want = .{ 1, 9, 2 } },
        .{ .pos = -99, .want = .{ 9, 1, 2 } }, // clamped at the front, not wrapped
    };
    for (cases) |c| {
        var doc = try doc_with(testing.allocator, &.{
            .{ .key = "t", .value = .{ .array = &.{ .{ .int32 = 1 }, .{ .int32 = 2 } } } },
        });
        defer doc.arena.deinit();
        const spec = [2]bson.Pair{
            .{ .key = "$each", .value = .{ .array = &.{.{ .int32 = 9 }} } },
            .{ .key = "$position", .value = .{ .int32 = c.pos } },
        };
        const arg = [1]bson.Pair{.{ .key = "t", .value = .{ .doc = &spec } }};
        try apply(&doc, &doc_of(&.{.{ .key = "$push", .value = .{ .doc = &arg } }}), .{});
        const t = doc.get("t").?.array;
        try testing.expectEqual(@as(usize, 3), t.len);
        for (t, 0..) |v, i| try testing.expectEqual(c.want[i], v.int32);
    }
}

test "$sort orders on a field of the elements" {
    var doc = try doc_with(testing.allocator, &.{
        .{ .key = "t", .value = .{ .array = &.{
            .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 3 } }} },
            .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} },
        } } },
    });
    defer doc.arena.deinit();
    try apply(&doc, &doc_of(&.{
        .{ .key = "$push", .value = .{ .doc = &.{.{ .key = "t", .value = .{ .doc = &.{
            .{ .key = "$each", .value = .{ .array = &.{
                .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 2 } }} },
            } } },
            .{ .key = "$sort", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} } },
        } } }} } },
    }), .{});
    const t = doc.get("t").?.array;
    try testing.expectEqual(@as(usize, 3), t.len);
    for (t, 1..) |v, want| try testing.expectEqual(@as(i32, @intCast(want)), v.doc[0].value.int32);
}

test "without $each there are no modifiers, only a value" {
    // The measured rule that makes `$each` the flag: `{$slice: 1}` on its own
    // is a document to push, not an instruction. Mutation check: treat any
    // `$`-prefixed key as a modifier and this stores nothing where mongod
    // stores a document.
    var doc = try doc_with(testing.allocator, &.{
        .{ .key = "t", .value = .{ .array = &.{.{ .int32 = 1 }} } },
    });
    defer doc.arena.deinit();
    try apply(&doc, &doc_of(&.{
        .{ .key = "$push", .value = .{ .doc = &.{.{ .key = "t", .value = .{ .doc = &.{
            .{ .key = "$slice", .value = .{ .int32 = 1 } },
        } } }} } },
    }), .{});
    const t = doc.get("t").?.array;
    try testing.expectEqual(@as(usize, 2), t.len);
    try testing.expect(t[1] == .doc);
}

test "a $push modifier that is not one, or is handed the wrong thing, is refused" {
    var doc = try doc_with(testing.allocator, &.{
        .{ .key = "t", .value = .{ .array = &.{.{ .int32 = 1 }} } },
    });
    defer doc.arena.deinit();
    const bad = [_]bson.Pair{
        .{ .key = "$bogus", .value = .{ .int32 = 1 } },
        .{ .key = "$slice", .value = .{ .string = "x" } },
        .{ .key = "$position", .value = .{ .string = "x" } },
    };
    for (bad) |m| {
        const spec = [2]bson.Pair{
            .{ .key = "$each", .value = .{ .array = &.{.{ .int32 = 3 }} } },
            m,
        };
        const arg = [1]bson.Pair{.{ .key = "t", .value = .{ .doc = &spec } }};
        try testing.expectError(error.BadPushModifier, apply(
            &doc,
            &doc_of(&.{.{ .key = "$push", .value = .{ .doc = &arg } }}),
            .{},
        ));
    }
    try testing.expectEqual(@as(usize, 1), doc.get("t").?.array.len);
}

test "a $sort pattern may name several fields, and ties fall through to the next" {
    // The measured shape: `{x: 1, y: -1}` orders on `x` first and breaks its
    // ties on `y` the other way. Mutation check: refuse a pattern with more
    // than one field, as this file did, and every case here is an error
    // instead -- which is what mongod accepts and answered.
    var doc = try doc_with(testing.allocator, &.{
        .{ .key = "t", .value = .{ .array = &.{
            .{ .doc = &.{ .{ .key = "x", .value = .{ .int32 = 2 } }, .{ .key = "y", .value = .{ .int32 = 1 } } } },
            .{ .doc = &.{ .{ .key = "x", .value = .{ .int32 = 1 } }, .{ .key = "y", .value = .{ .int32 = 1 } } } },
            .{ .doc = &.{ .{ .key = "x", .value = .{ .int32 = 1 } }, .{ .key = "y", .value = .{ .int32 = 2 } } } },
        } } },
    });
    defer doc.arena.deinit();
    try apply(&doc, &doc_of(&.{
        .{ .key = "$push", .value = .{ .doc = &.{.{ .key = "t", .value = .{ .doc = &.{
            .{ .key = "$each", .value = .{ .array = &.{} } },
            .{ .key = "$sort", .value = .{ .doc = &.{
                .{ .key = "x", .value = .{ .int32 = 1 } },
                .{ .key = "y", .value = .{ .int32 = -1 } },
            } } },
        } } }} } },
    }), .{});
    const t = doc.get("t").?.array;
    try testing.expectEqual(@as(usize, 3), t.len);
    const want = [3][2]i32{ .{ 1, 2 }, .{ 1, 1 }, .{ 2, 1 } };
    for (t, want) |v, pair| {
        try testing.expectEqual(pair[0], v.doc[0].value.int32);
        try testing.expectEqual(pair[1], v.doc[1].value.int32);
    }
}

test "$sort refuses every shape mongod refuses, each with its own error" {
    // Six sentences on 8.3.7, so six errors here. The pair worth keeping apart
    // is `$sort: 2` and a key pattern's `{a: 2}`: the first is refused and the
    // second is a direction, which is not a rule anyone would guess.
    var doc = try doc_with(testing.allocator, &.{
        .{ .key = "t", .value = .{ .array = &.{.{ .int32 = 1 }} } },
    });
    defer doc.arena.deinit();
    const bad = [_]struct { want: anyerror, sort: bson.Value }{
        .{ .want = error.BadPushSortOperand, .sort = .{ .string = "x" } },
        .{ .want = error.BadPushSortWhole, .sort = .{ .int32 = 2 } },
        .{ .want = error.EmptySortPattern, .sort = .{ .doc = &.{} } },
        .{ .want = error.EmptySortField, .sort = .{ .doc = &.{
            .{ .key = "", .value = .{ .int32 = 1 } },
        } } },
        .{ .want = error.DottedSortFieldEmptyPart, .sort = .{ .doc = &.{
            .{ .key = "p..q", .value = .{ .int32 = 1 } },
        } } },
        .{ .want = error.BadSortElementValue, .sort = .{ .doc = &.{
            .{ .key = "x", .value = .{ .int32 = 1 } },
            .{ .key = "y", .value = .{ .int32 = 0 } },
        } } },
    };
    for (bad) |case| {
        const spec = [2]bson.Pair{
            .{ .key = "$each", .value = .{ .array = &.{} } },
            .{ .key = "$sort", .value = case.sort },
        };
        const arg = [1]bson.Pair{.{ .key = "t", .value = .{ .doc = &spec } }};
        const u = doc_of(&.{.{ .key = "$push", .value = .{ .doc = &arg } }});
        try testing.expectError(case.want, apply(&doc, &u, .{}));
        // And refused by `validate` too, which is what makes it observable on
        // an update that matches no document at all.
        try testing.expectError(case.want, validate(u.pairs, .{}));
    }
    try testing.expectEqual(@as(usize, 1), doc.get("t").?.array.len);
}

test "a $sort direction is exactly 1 or -1, in any numeric type" {
    // `1.0` and a `long` 1 are directions; `0.5` and `-2` are not. The test is
    // on the value rather than the tag because mongod's is.
    const ok = [_]bson.Value{
        .{ .int32 = 1 },    .{ .int32 = -1 },
        .{ .double = 1.0 }, .{ .double = -1.0 },
        .{ .int64 = 1 },    .{ .int64 = -1 },
    };
    for (ok) |v| try testing.expect(is_sort_direction(v));
    const not = [_]bson.Value{
        .{ .int32 = 0 },    .{ .int32 = 2 },
        .{ .double = 0.5 }, .{ .double = -2.0 },
        .{ .string = "1" }, .null,
    };
    for (not) |v| try testing.expect(!is_sort_direction(v));
}

test "$setOnInsert writes only on the branch that inserts" {
    // Mutation check: drop the `opts.inserting` guard and the first half goes
    // red -- an update would gain a field that is only supposed to exist on a
    // document nobody had before.
    var updating = try doc_with(testing.allocator, &.{
        .{ .key = "_id", .value = .{ .int32 = 1 } },
        .{ .key = "a", .value = .{ .int32 = 100 } },
    });
    defer updating.arena.deinit();
    try apply(&updating, &doc_of(&.{
        .{ .key = "$setOnInsert", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} } },
        .{ .key = "$set", .value = .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 2 } }} } },
    }), .{});
    try testing.expectEqual(@as(i32, 100), updating.get("a").?.int32);
    try testing.expectEqual(@as(i32, 2), updating.get("b").?.int32);

    var inserting = try doc_with(testing.allocator, &.{.{ .key = "k", .value = .{ .int32 = 1 } }});
    defer inserting.arena.deinit();
    try apply(&inserting, &doc_of(&.{
        .{ .key = "$setOnInsert", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} } },
    }), .{ .inserting = true });
    try testing.expectEqual(@as(i32, 1), inserting.get("a").?.int32);
}

test "$setOnInsert may write _id, where $set may not" {
    // The one place the immutability rule does not apply: a document being
    // built has no identity yet to change.
    var doc = try doc_with(testing.allocator, &.{.{ .key = "k", .value = .{ .int32 = 1 } }});
    defer doc.arena.deinit();
    try apply(&doc, &doc_of(&.{
        .{ .key = "$setOnInsert", .value = .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 9 } }} } },
    }), .{ .inserting = true });
    try testing.expectEqual(@as(i32, 9), doc.get("_id").?.int32);

    try testing.expectError(error.ImmutableId, apply(&doc, &doc_of(&.{
        .{ .key = "$set", .value = .{ .doc = &.{.{ .key = "_id", .value = .{ .int32 = 8 } }} } },
    }), .{ .inserting = true }));
}

test "$currentDate writes the clock it was handed" {
    // The clock is a parameter, so the result is a value rather than a moving
    // target -- and the server passes the same one `ttl_sweep` reads.
    var doc = try doc_with(testing.allocator, &.{.{ .key = "a", .value = .{ .int32 = 1 } }});
    defer doc.arena.deinit();
    try apply(&doc, &doc_of(&.{
        .{
            .key = "$currentDate",
            .value = .{
                .doc = &.{
                    .{ .key = "d", .value = .{ .bool = true } },
                    // Measured: `false` writes a date too. The boolean says "a date",
                    // not "whether".
                    .{ .key = "f", .value = .{ .bool = false } },
                    .{ .key = "e", .value = .{ .doc = &.{.{ .key = "$type", .value = .{ .string = "date" } }} } },
                    .{ .key = "t", .value = .{ .doc = &.{.{ .key = "$type", .value = .{ .string = "timestamp" } }} } },
                },
            },
        },
    }), .{ .now_ms = 1_700_000_000_123 });
    try testing.expectEqual(@as(i64, 1_700_000_000_123), doc.get("d").?.datetime);
    try testing.expectEqual(@as(i64, 1_700_000_000_123), doc.get("f").?.datetime);
    try testing.expectEqual(@as(i64, 1_700_000_000_123), doc.get("e").?.datetime);
    // Seconds in the high 32 bits, an ordinal in the low ones.
    try testing.expectEqual(@as(u64, (1_700_000_000 << 32) | 1), doc.get("t").?.timestamp);
}

test "$currentDate refuses an operand that names no type" {
    var doc = try doc_with(testing.allocator, &.{.{ .key = "a", .value = .{ .int32 = 1 } }});
    defer doc.arena.deinit();
    var diag: Diagnostic = .{};
    try testing.expectError(error.BadCurrentDateType, apply(&doc, &doc_of(&.{
        .{ .key = "$currentDate", .value = .{ .doc = &.{
            .{ .key = "d", .value = .{ .doc = &.{.{ .key = "$type", .value = .{ .string = "nope" } }} } },
        } } },
    }), .{ .diag = &diag }));
    try testing.expectError(error.BadCurrentDateType, apply(&doc, &doc_of(&.{
        .{ .key = "$currentDate", .value = .{ .doc = &.{
            .{ .key = "d", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} } },
        } } },
    }), .{ .diag = &diag }));
    try testing.expectError(error.BadCurrentDateOperand, apply(&doc, &doc_of(&.{
        .{ .key = "$currentDate", .value = .{ .doc = &.{.{ .key = "d", .value = .{ .int32 = 1 } }} } },
    }), .{ .diag = &diag }));
    try testing.expectEqualStrings("int", diag.other);
    try testing.expect(doc.get("d") == null);
}

test "two paths in one update may not decide the same field" {
    // ConflictingUpdateOperators: writing `a` and `a.b` in one update leaves
    // the result depending on which operator ran first, so mongod refuses
    // rather than picking an order. Measured, across operators and within one.
    var doc = try doc_with(testing.allocator, &.{
        .{ .key = "a", .value = .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 1 } }} } },
    });
    defer doc.arena.deinit();
    var diag: Diagnostic = .{};

    // Across two operators, on the same path.
    try testing.expectError(error.ConflictingUpdate, apply(&doc, &doc_of(&.{
        .{ .key = "$set", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 2 } }} } },
        .{ .key = "$inc", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} } },
    }), .{ .diag = &diag }));
    try testing.expectEqualStrings("a", diag.segment);

    // Across two operators, one path a prefix of the other.
    try testing.expectError(error.ConflictingUpdate, apply(&doc, &doc_of(&.{
        .{ .key = "$set", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 2 } }} } },
        .{ .key = "$inc", .value = .{ .doc = &.{.{ .key = "a.b", .value = .{ .int32 = 1 } }} } },
    }), .{ .diag = &diag }));
    try testing.expectEqualStrings("a.b", diag.path);
    try testing.expectEqualStrings("a", diag.segment);

    // Within one operator.
    try testing.expectError(error.ConflictingUpdate, apply(&doc, &doc_of(&.{
        .{ .key = "$set", .value = .{ .doc = &.{
            .{ .key = "a", .value = .{ .int32 = 2 } },
            .{ .key = "a.b", .value = .{ .int32 = 3 } },
        } } },
    }), .{ .diag = &diag }));

    // `$rename` writes both ends, so both count.
    try testing.expectError(error.ConflictingUpdate, apply(&doc, &doc_of(&.{
        .{ .key = "$rename", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .string = "c" } }} } },
        .{ .key = "$set", .value = .{ .doc = &.{.{ .key = "c", .value = .{ .int32 = 5 } }} } },
    }), .{ .diag = &diag }));

    // Siblings are not a conflict. Mutation check: compare paths with plain
    // `startsWith` and this goes red -- `a.b` starts with `a.bb`'s prefix in
    // the string sense and neither decides the other.
    try apply(&doc, &doc_of(&.{
        .{ .key = "$set", .value = .{ .doc = &.{.{ .key = "a.b", .value = .{ .int32 = 2 } }} } },
        .{ .key = "$inc", .value = .{ .doc = &.{.{ .key = "a.bb", .value = .{ .int32 = 1 } }} } },
    }), .{});
    try testing.expectEqual(@as(i32, 2), doc.get("a").?.doc[0].value.int32);
}

test "a name that is not an operator is refused, not skipped" {
    // It used to be `InvalidUpdate` -> BadValue, which is the right shape but
    // the wrong code; mongod answers FailedToParse (9) and names the modifier.
    // The reason it matters is the alternative nobody chose: skipping an
    // unknown operator would make a typo an update the client believes ran.
    var doc = try doc_with(testing.allocator, &.{.{ .key = "a", .value = .{ .int32 = 1 } }});
    defer doc.arena.deinit();
    var diag: Diagnostic = .{};
    try testing.expectError(error.UnknownModifier, apply(&doc, &doc_of(&.{
        .{ .key = "$bogus", .value = .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} } },
    }), .{ .diag = &diag }));
    try testing.expectEqualStrings("$bogus", diag.segment);

    // Even beside a good one, and nothing the good one asked for lands.
    try testing.expectError(error.UnknownModifier, apply(&doc, &doc_of(&.{
        .{ .key = "$set", .value = .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 1 } }} } },
        .{ .key = "$bogus", .value = .{ .doc = &.{} } },
    }), .{}));
    try testing.expect(doc.get("b") == null);

    // A known operator handed something that is not a document of fields.
    try testing.expectError(error.ModifierNeedsFields, apply(&doc, &doc_of(&.{
        .{ .key = "$set", .value = .{ .int32 = 1 } },
    }), .{ .diag = &diag }));
    try testing.expectEqualStrings("int", diag.segment);
}
