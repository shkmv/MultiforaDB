//! Query engine: filter matching (MongoDB query operators), sorting by
//! canonical BSON order, and projections. Includes a small backtracking
//! regex engine for $regex.

const std = @import("std");
const bson = @import("bson.zig");

// ---------------------------------------------------------------------------
// Filter matching
// ---------------------------------------------------------------------------

/// The byte matcher reads stored (canonical, validated) bytes, so InvalidBson
/// from the walker means a storage bug, not hostile input. It is still an
/// error, not a panic.
/// `RegexTooComplex`: a match exceeded `regex_step_limit`. It is refused
/// because nothing else would stop it.
pub const QueryError = error{ OutOfMemory, InvalidBson, RegexTooComplex };

// ---------------------------------------------------------------------------
// Filter validation
// ---------------------------------------------------------------------------

/// Why a filter was refused, so the reply can name the operator and the
/// reason. Borrowed from the filter document, which outlives the call.
pub const FilterDiagnostic = struct {
    operator: []const u8 = "",
    /// The field the operator is under, for messages that name it.
    field: []const u8 = "",
    /// A name the message quotes, such as `$type`'s unknown alias.
    detail: []const u8 = "",
    /// A number the message quotes, such as `$type`'s invalid code.
    number: f64 = 0,
    kind: Kind = .unknown,

    /// One per mongod error message, measured on 8.3.7. An enum instead of an
    /// error set because most share a code (BadValue) and differ only in the
    /// message; `commands.zig` renders them with its other messages.
    pub const Kind = enum {
        /// A `$`-name that is not an operator.
        unknown,
        /// The same at the top level of a filter, where mongod's message is
        /// longer and mentions `$getField`.
        unknown_top_level,
        /// An operator mongod implements and this server does not. Refused
        /// per amendment A6: an unsupported construct must not return
        /// "no matches".
        unsupported,
        operand_not_array,
        operand_empty_array,
        branch_not_document,
        not_operand,
        in_needs_array,
        all_needs_array,
        size_needs_number,
        regex_needs_string,
        /// A regex as the operand of `$lt`/`$lte`/`$gt`/`$gte`. Patterns have no
        /// order, so mongod refuses it. This server used to compare the
        /// pattern's text silently.
        regex_operand,
        /// A pattern using syntax the regex engine does not implement; the
        /// construct is in `detail`. Refused instead of being misread.
        regex_unsupported,
        /// Longer than mongod's 32764 bytes.
        regex_too_long,
        /// `$type` and `$mod`, for which mongod has a message per case.
        unknown_type_alias,
        invalid_type_code,
        invalid_type_code_zero,
        type_operand,
        type_needs_one,
        mod_not_array,
        mod_too_few,
        mod_too_many,
        mod_divisor_not_number,
        mod_divisor_zero,

        /// Not every refusal here is BadValue: measured, `$type: []` is
        /// FailedToParse and `$type: true` is TypeMismatch.
        pub fn code(self: Kind) u16 {
            return switch (self) {
                .type_needs_one => 9,
                .type_operand => 14,
                .regex_too_long => 51091,
                else => 2,
            };
        }
    };
};

pub const FilterError = error{ BadFilter, OutOfMemory };

/// How deep a filter's logical operators may nest. Far beyond what drivers
/// send; any walk over client input needs a bound.
const max_filter_depth = 32;

/// Operators mongod implements at the top level of a filter and this server
/// does not. Listed separately from unknown operators because a client using
/// one of these wrote valid MongoDB.
/// `$expr` is usually compiled out of the filter by
/// `commands.refuse_filter_ctx` before this validation runs. One that reaches
/// this list was nested where extraction cannot reach it, inside `$or` or
/// `$nor`, where pulling a clause out would change the filter's meaning.
const unsupported_top_level = [_][]const u8{
    "$expr", "$where", "$text", "$jsonSchema", "$sampleRate", "$alwaysTrue", "$alwaysFalse",
};

/// The same for operators that sit under a field name.
const unsupported_field_ops = [_][]const u8{
    "$bitsAllSet",  "$bitsAnySet",    "$bitsAllClear", "$bitsAnyClear",
    "$geoWithin",   "$geoIntersects", "$near",         "$nearSphere",
    "$maxDistance", "$minDistance",   "$jsonSchema",   "$expr",
    "$rand",
};

fn named_in(list: []const []const u8, name: []const u8) bool {
    for (list) |n| if (std.mem.eql(u8, name, n)) return true;
    return false;
}

/// Refuse every filter this engine cannot answer exactly, before it runs
/// against any document.
///
/// Previously an operator the matcher did not recognise matched nothing, so
/// `{x: {$bogus: 1}}` answered `ok: 1` with an empty result on `find`,
/// `count`, `distinct` and `aggregate`. A typo, a malformed operand and an
/// unsupported MongoDB feature all looked like "no documents match". mongod
/// refuses all three at parse time, so an unknown operator is an error even
/// on an empty collection.
///
/// Validating here instead of in the matcher keeps the hot path unchanged:
/// `matches` cannot fail on a filter that passed. `update.validate` does the
/// same for update documents.
pub fn validate_filter(filter: []const bson.Pair, diag: *FilterDiagnostic) FilterError!void {
    return validate_filter_doc(filter, diag, 0);
}

fn validate_filter_doc(
    pairs: []const bson.Pair,
    diag: *FilterDiagnostic,
    depth: usize,
) FilterError!void {
    if (depth >= max_filter_depth) return refuse(diag, "", .unsupported);
    for (pairs) |p| {
        if (p.key.len == 0 or p.key[0] != '$') {
            diag.field = p.key;
            try validate_predicate(p.value, diag, depth);
            continue;
        }
        if (std.mem.eql(u8, p.key, "$and") or
            std.mem.eql(u8, p.key, "$or") or
            std.mem.eql(u8, p.key, "$nor"))
        {
            for (try logical_branches(p, diag)) |branch| {
                try validate_filter_doc(branch.doc, diag, depth + 1);
            }
            continue;
        }
        // Carries no predicate: mongod parses it and ignores it.
        if (std.mem.eql(u8, p.key, "$comment")) continue;
        if (named_in(&unsupported_top_level, p.key)) return refuse(diag, p.key, .unsupported);
        return refuse(diag, p.key, .unknown_top_level);
    }
}

/// The value under a field name: an operator document, or data to compare.
fn validate_predicate(value: bson.Value, diag: *FilterDiagnostic, depth: usize) FilterError!void {
    if (value == .regex) {
        return validate_regex(diag, "$regex", value.regex.pattern, value.regex.options);
    }
    const ops = is_operator_doc(value) orelse return;
    for (ops) |p| try validate_operator(p.key, p.value, diag, depth);
}

fn validate_operator(
    name: []const u8,
    operand: bson.Value,
    diag: *FilterDiagnostic,
    depth: usize,
) FilterError!void {
    if (depth >= max_filter_depth) return refuse(diag, name, .unsupported);
    switch (parse_op(name)) {
        .eq, .ne, .exists => {},
        .options => if (operand == .string and regex_flags(operand.string) == null) {
            diag.detail = "an option other than i, m, s and u";
            return refuse(diag, name, .regex_unsupported);
        },
        .gt, .gte, .lt, .lte => if (operand == .regex) {
            const field = diag.field;
            const e = refuse(diag, name, .regex_operand);
            diag.field = field;
            return e;
        },
        .in, .nin => {
            if (operand != .array) return refuse(diag, name, .in_needs_array);
            for (operand.array) |m| if (m == .regex) {
                try validate_regex(diag, name, m.regex.pattern, m.regex.options);
            };
        },
        .all => if (operand != .array) return refuse(diag, name, .all_needs_array),
        .size => if (!operand.is_number()) return refuse(diag, name, .size_needs_number),
        .regex => switch (operand) {
            .string => |pattern| try validate_regex(diag, name, pattern, ""),
            .regex => |r| try validate_regex(diag, name, r.pattern, r.options),
            else => return refuse(diag, name, .regex_needs_string),
        },
        // `$not` negates one field's predicate, so its operand is that
        // predicate: an operator document or a regex, never a value.
        .not => switch (operand) {
            .regex => |r| try validate_regex(diag, name, r.pattern, r.options),
            .doc => |sub| {
                if (sub.len == 0 or !all_operator_keys(sub)) return refuse(diag, name, .not_operand);
                for (sub) |p| try validate_operator(p.key, p.value, diag, depth + 1);
            },
            else => return refuse(diag, name, .not_operand),
        },
        // `$elemMatch` takes either a set of operators about the element
        // itself or a whole filter about the element's fields.
        .elem_match => switch (operand) {
            .doc => |sub| {
                if (is_operator_doc(operand)) |ops| {
                    for (ops) |p| try validate_operator(p.key, p.value, diag, depth + 1);
                } else {
                    try validate_filter_doc(sub, diag, depth + 1);
                }
            },
            else => return refuse(diag, name, .not_operand),
        },
        .type => try validate_type_operand(operand, diag),
        .mod => {
            const members = switch (operand) {
                .array => |a| a,
                else => return refuse(diag, name, .mod_not_array),
            };
            if (members.len < 2) return refuse(diag, name, .mod_too_few);
            if (members.len > 2) return refuse(diag, name, .mod_too_many);
            if (!members[0].is_number() or !members[1].is_number()) {
                return refuse(diag, name, .mod_divisor_not_number);
            }
            if (@trunc(members[0].as_f128()) == 0) return refuse(diag, name, .mod_divisor_zero);
        },
        .unknown => {
            if (named_in(&unsupported_field_ops, name)) return refuse(diag, name, .unsupported);
            return refuse(diag, name, .unknown);
        },
    }
}

/// `$type`'s operand: an alias, a numeric code, or an array of them. Every
/// refusal here was measured on 8.3.7, and the codes differ: an empty array
/// is FailedToParse, a bool is TypeMismatch, and the rest are BadValue.
fn validate_type_operand(operand: bson.Value, diag: *FilterDiagnostic) FilterError!void {
    switch (operand) {
        .array => |members| {
            if (members.len == 0) return refuse(diag, "$type", .type_needs_one);
            for (members) |m| try validate_type_operand(m, diag);
        },
        .string => |name| {
            // The only alias that is not a single type: all numeric types.
            if (std.mem.eql(u8, name, "number")) return;
            if (type_aliases.get(name) == null) {
                diag.detail = name;
                return refuse(diag, "$type", .unknown_type_alias);
            }
        },
        else => {
            if (!operand.is_number()) return refuse(diag, "$type", .type_operand);
            const n = operand.as_f128();
            if (n != @trunc(n) or !type_code_valid(@intFromFloat(n))) {
                diag.number = @floatCast(n);
                return refuse(diag, "$type", if (n == 0) .invalid_type_code_zero else .invalid_type_code);
            }
        },
    }
}

/// `$pull`'s condition, a query about one element, parsed with both grammars
/// at once: `{$gt: 5}` is a field-level operator applied to the element,
/// `{$or: [...]}` is a top-level one applied to it as a document, and
/// `{b: 1}` is a filter over its fields. All three measured on 8.3.7. An
/// unknown name gets the top-level message even though a field-level operator
/// is accepted in the same position.
pub fn validate_pull_condition(condition: bson.Value, diag: *FilterDiagnostic) FilterError!void {
    const pairs = switch (condition) {
        .doc => |d| d,
        .regex => |r| return validate_regex(diag, "$regex", r.pattern, r.options),
        // A plain value is an equality against the element.
        else => return,
    };
    if (pairs.len == 0 or !all_operator_keys(pairs)) return validate_filter_doc(pairs, diag, 0);
    for (pairs) |p| {
        if (std.mem.eql(u8, p.key, "$and") or
            std.mem.eql(u8, p.key, "$or") or
            std.mem.eql(u8, p.key, "$nor"))
        {
            for (try logical_branches(p, diag)) |branch| {
                try validate_filter_doc(branch.doc, diag, 1);
            }
            continue;
        }
        if (parse_op(p.key) != .unknown) {
            try validate_operator(p.key, p.value, diag, 1);
            continue;
        }
        if (named_in(&unsupported_field_ops, p.key) or named_in(&unsupported_top_level, p.key)) {
            return refuse(diag, p.key, .unsupported);
        }
        return refuse(diag, p.key, .unknown_top_level);
    }
}

/// A logical operator's branches. Refuses the three shapes mongod refuses,
/// with the same messages an `arrayFilters` entry gets, since mongod uses the
/// same parser there.
fn logical_branches(p: bson.Pair, diag: *FilterDiagnostic) FilterError![]const bson.Value {
    const branches = switch (p.value) {
        .array => |a| a,
        else => return refuse(diag, p.key, .operand_not_array),
    };
    if (branches.len == 0) return refuse(diag, p.key, .operand_empty_array);
    for (branches) |b| if (b != .doc) return refuse(diag, p.key, .branch_not_document);
    return branches;
}

/// Refuse a pattern the regex engine cannot match exactly, before any
/// document is read.
fn validate_regex(
    diag: *FilterDiagnostic,
    operator: []const u8,
    pattern: []const u8,
    options: []const u8,
) FilterError!void {
    if (pattern.len > regex_max_len) return refuse(diag, operator, .regex_too_long);
    diag.detail = regex_refusal(pattern, options) orelse return;
    return refuse(diag, operator, .regex_unsupported);
}

fn refuse(diag: *FilterDiagnostic, operator: []const u8, kind: FilterDiagnostic.Kind) FilterError {
    diag.* = .{
        .operator = operator,
        .field = diag.field,
        .detail = diag.detail,
        .number = diag.number,
        .kind = kind,
    };
    return error.BadFilter;
}

pub fn matches(
    gpa: std.mem.Allocator,
    filter: *const bson.Document,
    doc: *const bson.Document,
) QueryError!bool {
    for (filter.pairs) |p| {
        if (p.key.len > 0 and p.key[0] == '$') {
            if (!try match_top_level(gpa, p.key, p.value, doc)) return false;
        } else {
            if (!try field_matches(gpa, p.key, p.value, doc)) return false;
        }
    }
    return true;
}

fn match_top_level(
    gpa: std.mem.Allocator,
    op: []const u8,
    value: bson.Value,
    doc: *const bson.Document,
) QueryError!bool {
    if (std.mem.eql(u8, op, "$and") or std.mem.eql(u8, op, "$or")) {
        const want_and = std.mem.eql(u8, op, "$and");
        const filters = switch (value) {
            .array => |arr| arr,
            else => return false,
        };
        for (filters) |item| {
            const f = switch (item) {
                .doc => |pairs| pairs,
                else => return false,
            };
            const matched = try matches(gpa, &.{ .arena = undefined, .pairs = f }, doc);
            if (want_and and !matched) return false;
            if (!want_and and matched) return true;
        }
        return want_and;
    }
    // Carries no predicate: mongod parses it, ignores it, and matches. Treating
    // it as an unknown top-level operator made `{a: 3, $comment: "x"}` match
    // nothing.
    if (std.mem.eql(u8, op, "$comment")) return true;
    if (std.mem.eql(u8, op, "$nor")) {
        const filters = switch (value) {
            .array => |arr| arr,
            else => return false,
        };
        for (filters) |item| {
            const f = switch (item) {
                .doc => |pairs| pairs,
                else => return false,
            };
            if (try matches(gpa, &.{ .arena = undefined, .pairs = f }, doc)) return false;
        }
        return true;
    }
    return false;
}

/// True when every key is an operator this file matches against a value:
/// `$gt`, `$in`, `$size` and the rest, but not `$and`/`$or`/`$nor`, which take
/// whole filters and so apply to a document.
///
/// Used by `$pull`: its condition may be either kind, which decides whether
/// the operators apply to the element itself or to its fields.
pub fn all_field_operator_keys(pairs: []const bson.Pair) bool {
    if (pairs.len == 0) return false;
    for (pairs) |p| {
        if (p.key.len == 0 or p.key[0] != '$') return false;
        if (parse_op(p.key) == .unknown) return false;
    }
    return true;
}

/// True when every key is a `$`-prefixed operator. The single definition of an
/// operator document, used by filters, $elemMatch, $pull and upsert-document
/// construction.
pub fn all_operator_keys(pairs: []const bson.Pair) bool {
    if (pairs.len == 0) return false;
    for (pairs) |p| {
        if (p.key.len == 0 or p.key[0] != '$') return false;
    }
    return true;
}

/// The operator document under a field, or null when the value is data.
///
/// An empty document is data: `{a: {}}` asks for a field holding the empty
/// document, as in mongod. Treating it as an empty operator list made it match
/// every document in the collection.
fn is_operator_doc(value: bson.Value) ?[]const bson.Pair {
    const pairs = switch (value) {
        .doc => |p| p,
        else => return null,
    };
    // The first key decides, as for update documents (`update.is_replacement`)
    // and as mongod does for a predicate: `{$gt: 1, b: 2}` is operators, with
    // `b` an unknown one; `{b: 2, $gt: 1}` is a document to compare against
    // and matches nothing. Requiring every key to be `$`-prefixed made the
    // first case a silent no-match instead of mongod's error.
    if (pairs.len == 0 or pairs[0].key.len == 0 or pairs[0].key[0] != '$') return null;
    return pairs;
}

/// Values a path yields before spilling to the heap. A document almost always
/// yields one value per field, and arrays a few. Collecting them on the stack
/// removes an allocate/free pair per filter field per candidate document,
/// which is the dominant cost of a collection scan.
const inline_candidates = 8;

fn field_matches(
    gpa: std.mem.Allocator,
    path: []const u8,
    expected: bson.Value,
    doc: *const bson.Document,
) QueryError!bool {
    var buffer: [inline_candidates * @sizeOf(bson.Value)]u8 align(@alignOf(bson.Value)) = undefined;
    var stack_fallback = std.heap.BufferFirstAllocator.init(&buffer, gpa);
    const alloc = stack_fallback.allocator();

    var candidates: std.ArrayListUnmanaged(bson.Value) = .empty;
    defer candidates.deinit(alloc);
    try collect_values(alloc, doc.pairs, path, &candidates, 0);
    try expand_arrays(alloc, &candidates);
    // A dotted path is always checked: it can distribute over an array where
    // one element has a value and another is missing, so values were
    // collected and the null is still needed. A single-segment path cannot
    // distribute, so only the empty case matters, which keeps the second walk
    // off the common path.
    const absent = (candidates.items.len == 0 or dotted(path)) and
        path_absent(doc.pairs, path, 0);
    return apply_expected(gpa, expected, candidates.items, absent);
}

/// The byte counterpart of field_matches: collects values by walking the
/// canonical BSON element stream of a stored document, skipping by length
/// any field the filter does not name.
fn field_matches_bytes(
    gpa: std.mem.Allocator,
    path: []const u8,
    expected: bson.Value,
    bytes: []const u8,
) QueryError!bool {
    // An arena, not a stack fallback: the byte walker materializes nested
    // doc/array values (whole-array equality, nested docs) into the given
    // allocator, and they must be freed with it.
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const alloc = arena.allocator();

    var candidates: std.ArrayListUnmanaged(bson.Value) = .empty;
    try collect_values_bytes(alloc, bytes, path, &candidates, 0);
    try expand_arrays(alloc, &candidates);
    const absent = (candidates.items.len == 0 or dotted(path)) and
        path_absent_bytes(bytes, path, 0);
    return apply_expected(gpa, expected, candidates.items, absent);
}

/// MongoDB applies queries to array elements as well as to the array itself.
/// Iterates up to the snapshot length and re-reads items each iteration:
/// appending may reallocate the buffer and invalidate a captured slice.
fn expand_arrays(
    alloc: std.mem.Allocator,
    candidates: *std.ArrayListUnmanaged(bson.Value),
) QueryError!void {
    const direct_count = candidates.items.len;
    var i: usize = 0;
    while (i < direct_count) : (i += 1) {
        const a = candidates.items[i];
        if (a == .array) {
            for (a.array) |elem| try candidates.append(alloc, elem);
        }
    }
}

/// The operator/equality half of field matching, shared by the tree and
/// byte collectors.
fn apply_expected(
    gpa: std.mem.Allocator,
    expected: bson.Value,
    candidates: []const bson.Value,
    absent: bool,
) QueryError!bool {
    if (is_operator_doc(expected)) |pairs| {
        // $options modifies $regex wherever it appears in the document, so it
        // must be known before any operator runs.
        var options: []const u8 = "";
        for (pairs) |p| {
            if (parse_op(p.key) == .options and p.value == .string) options = p.value.string;
        }
        for (pairs) |p| {
            const op = parse_op(p.key);
            if (op == .options) continue;
            if (!try match_operator(gpa, op, p.value, candidates, options, absent)) return false;
        }
        return true;
    }
    // Bare BSON regex value: {field: /re/} behaves like {$regex: "re"}.
    if (expected == .regex) {
        for (candidates) |a| {
            if (a != .string) continue;
            const r = expected.regex;
            if (try regex_match(gpa, r.pattern, r.options, a.string)) return true;
        }
        return false;
    }
    // Bare equality: matches if any candidate equals the expected value. A
    // missing path also contributes a null besides any values it yielded.
    for (candidates) |actual| {
        if (bson.compare(actual, expected) == .eq) return true;
    }
    if (absent and bson.compare(.null, expected) == .eq) return true;
    return false;
}

/// A missing path is null to the equality family, and only to it.
///
/// `{a: null}` matches a document with no `a` as well as one with an explicit
/// null. `{a: {$lt: 5}}` does not, even though null sorts below 5;
/// `{a: {$exists: false}}` must still see that nothing is there;
/// `{a: {$type: "null"}}` stays false. So this supplies a single null instead
/// of collecting one, and only for equality operators.
///
/// The index layer already agreed: `index.build_entries` stores a missing
/// field as null in a non-sparse index, and the planner's sparse guard stops
/// this query from reading an index that skipped those documents. Before this
/// the matcher disagreed, and the guard protected behaviour that did not
/// exist.
const missing_as_null = [_]bson.Value{.null};

/// The missing null is added to the values the path yielded, not used only
/// when it yielded nothing. One measured document shows the difference.
///
/// `{a: [{b: 1}, {}]}` under `{"a.b": null}` matches on mongod: the path
/// distributes, the first element yields 1, the second is missing `b`, and a
/// missing value inside an array element is a null. Substituting only when
/// nothing was collected handled the empty and scalar cases and missed this
/// one, because the first element had already produced a candidate.
///
/// Implemented by running the operator twice, once over the values and once
/// over a lone null, and combining. `$eq`, `$in` and the four inequalities are
/// satisfied by any candidate. `$ne` and `$nin` are negations and must hold for
/// every candidate, so a null that must be excluded excludes the document.
fn absent_null_combines(op: Op) enum { any, all } {
    return switch (op) {
        .ne, .nin => .all,
        else => .any,
    };
}

fn dotted(path: []const u8) bool {
    return std.mem.indexOfScalar(u8, path, '.') != null;
}

/// Whether a path is missing, as opposed to present and empty: the difference
/// between `{a: 7}` and `{a: []}` under `{"a.b": null}`.
///
/// Measured: mongod matches the first and not the second. Both yield no values
/// here, so "nothing collected" cannot be the test. An array on the path
/// distributes, and an array with no document to descend into has no values
/// but no missing field either. A path that never distributed, or that
/// distributed onto an element missing the rest of the path, is missing and
/// reads as null to the equality family.
///
/// Computed by a separate walk, not by the collectors, and only when needed
/// (see `field_matches`). Reporting it from both collectors would add a second
/// out-parameter to the hot path of every filter field of every scanned
/// document.
fn path_absent(pairs: []const bson.Pair, path: []const u8, depth: usize) bool {
    if (depth > 8) return false;
    var it = std.mem.splitScalar(u8, path, '.');
    const first = it.next() orelse return false;
    const rest = it.rest();
    var found = false;
    for (pairs) |p| {
        if (!std.mem.eql(u8, p.key, first)) continue;
        found = true;
        // The field exists and is the whole path, so it produced a value and
        // this function should not have been called.
        if (rest.len == 0) return false;
        if (value_absent(p.value, rest, depth + 1)) return true;
    }
    return !found;
}

fn value_absent(v: bson.Value, path: []const u8, depth: usize) bool {
    if (depth > 8) return false;
    switch (v) {
        .doc => |pairs| return path_absent(pairs, path, depth),
        .array => |items| {
            // A numeric segment addresses one element; past the end is missing,
            // like a missing field.
            var pit = std.mem.splitScalar(u8, path, '.');
            const seg = pit.next() orelse return false;
            if (std.fmt.parseInt(usize, seg, 10)) |idx| {
                if (idx >= items.len) return true;
                const rest = pit.rest();
                if (rest.len == 0) return false;
                return value_absent(items[idx], rest, depth + 1);
            } else |_| {}
            // Distributing. Only a document element can be missing the rest of
            // the path; a scalar element contributes nothing, so an array with
            // no document elements is not missing.
            for (items) |item| {
                if (item == .doc and path_absent(item.doc, path, depth)) return true;
            }
            return false;
        },
        // The path descends into something that cannot hold it.
        else => return true,
    }
}

/// The byte counterpart, kept next to it: the two collectors must agree about
/// every path.
fn path_absent_bytes(bytes: []const u8, path: []const u8, depth: usize) bool {
    if (depth > 8) return false;
    var it = std.mem.splitScalar(u8, path, '.');
    const first = it.next() orelse return false;
    const rest = it.rest();
    var found = false;
    var idx: usize = 4;
    while (idx + 1 < bytes.len and bytes[idx] != 0) {
        const tag = bytes[idx];
        idx += 1;
        const key = bson.element_key(bytes, &idx) orelse return !found;
        if (std.mem.eql(u8, key, first)) {
            found = true;
            if (rest.len == 0) return false;
            if (value_absent_bytes(bytes, &idx, tag, rest, depth + 1)) return true;
        } else {
            bson.skip_value(bytes, &idx, tag) catch return !found;
        }
    }
    return !found;
}

fn value_absent_bytes(bytes: []const u8, idx: *usize, tag: u8, path: []const u8, depth: usize) bool {
    if (depth > 8) {
        bson.skip_value(bytes, idx, tag) catch {};
        return false;
    }
    switch (tag) {
        0x03 => {
            const start = idx.*;
            const total: u32 = std.mem.readInt(u32, bytes[start..][0..4], .little);
            idx.* = start + total;
            return path_absent_bytes(bytes[start..], path, depth);
        },
        0x04 => {
            const start = idx.*;
            const total: u32 = std.mem.readInt(u32, bytes[start..][0..4], .little);
            const array_end = start + total;
            idx.* = array_end;
            var pit = std.mem.splitScalar(u8, path, '.');
            const seg = pit.next() orelse return false;
            const rest = pit.rest();
            if (std.fmt.parseInt(usize, seg, 10)) |want| {
                var e: usize = 0;
                var a = start + 4;
                while (a < array_end - 1 and bytes[a] != 0) {
                    const atag = bytes[a];
                    a += 1;
                    _ = bson.element_key(bytes, &a) orelse return false;
                    if (e == want) {
                        if (rest.len == 0) return false;
                        return value_absent_bytes(bytes, &a, atag, rest, depth + 1);
                    }
                    bson.skip_value(bytes, &a, atag) catch return false;
                    e += 1;
                }
                // Past the end of the array: missing.
                return true;
            } else |_| {}
            var a = start + 4;
            while (a < array_end - 1 and bytes[a] != 0) {
                const atag = bytes[a];
                a += 1;
                _ = bson.element_key(bytes, &a) orelse return false;
                if (atag == 0x03 and path_absent_bytes(bytes[a..], path, depth)) return true;
                bson.skip_value(bytes, &a, atag) catch return false;
            }
            return false;
        },
        else => {
            bson.skip_value(bytes, idx, tag) catch {};
            return true;
        },
    }
}

/// Which operators read a missing field as null instead of as no value.
/// `$ne` and `$nin` are included because they are negations:
/// `{a: {$ne: null}}` must exclude a document with no `a`.
///
/// The four inequalities are included too, as measured on mongod:
/// `{a: {$lte: null}}`, `{a: {$gte: null}}` and `{a: {$gte: MinKey()}}` match
/// a missing field. The last means "every document, any type", and it used
/// to skip documents without the field.
///
/// The strict ones are unaffected: `$lt: null` and `$gt: null` still match
/// nothing, because null is neither less nor greater than itself.
fn equality_family(op: Op) bool {
    return switch (op) {
        .eq, .ne, .in, .nin, .gt, .gte, .lt, .lte => true,
        else => false,
    };
}

/// Whether a stored document (canonical BSON bytes) matches `filter`. The
/// byte counterpart of `matches`, used by scans. Same semantics, but fields
/// the filter does not name are skipped by length instead of materialized.
pub fn matches_bytes(
    gpa: std.mem.Allocator,
    filter: []const bson.Pair,
    bytes: []const u8,
) QueryError!bool {
    for (filter) |p| {
        if (p.key.len > 0 and p.key[0] == '$') {
            if (!try match_top_level_bytes(gpa, p.key, p.value, bytes)) return false;
        } else {
            if (!try field_matches_bytes(gpa, p.key, p.value, bytes)) return false;
        }
    }
    return true;
}

fn match_top_level_bytes(
    gpa: std.mem.Allocator,
    op: []const u8,
    value: bson.Value,
    bytes: []const u8,
) QueryError!bool {
    if (std.mem.eql(u8, op, "$and") or std.mem.eql(u8, op, "$or")) {
        const want_and = std.mem.eql(u8, op, "$and");
        const filters = switch (value) {
            .array => |arr| arr,
            else => return false,
        };
        for (filters) |item| {
            const f = switch (item) {
                .doc => |pairs| pairs,
                else => return false,
            };
            const matched = try matches_bytes(gpa, f, bytes);
            if (want_and and !matched) return false;
            if (!want_and and matched) return true;
        }
        return want_and;
    }
    // Ignored, as in `matches`: if the two matchers disagreed, a filter with
    // `$comment` would answer differently through an index and a scan.
    if (std.mem.eql(u8, op, "$comment")) return true;
    if (std.mem.eql(u8, op, "$nor")) {
        const filters = switch (value) {
            .array => |arr| arr,
            else => return false,
        };
        for (filters) |item| {
            const f = switch (item) {
                .doc => |pairs| pairs,
                else => return false,
            };
            if (try matches_bytes(gpa, f, bytes)) return false;
        }
        return true;
    }
    return false;
}

/// Collect values reachable at `path` from a document's canonical bytes. The
/// byte counterpart of `collect_values`: same traversal, same order, same
/// multikey semantics. Appends into `out`.
pub fn collect_values_bytes(
    gpa: std.mem.Allocator,
    bytes: []const u8,
    path: []const u8,
    out: *std.ArrayListUnmanaged(bson.Value),
    depth: usize,
) QueryError!void {
    var it = std.mem.splitScalar(u8, path, '.');
    const first = it.next() orelse return;
    const rest = it.rest();

    var idx: usize = 4; // skip the document length prefix
    while (idx + 1 < bytes.len and bytes[idx] != 0) {
        const tag = bytes[idx];
        idx += 1;
        const key = bson.element_key(bytes, &idx) orelse return;
        if (std.mem.eql(u8, key, first)) {
            if (rest.len == 0) {
                if (depth < 8) {
                    try out.append(gpa, try bson.read_value(gpa, bytes, &idx, tag));
                } else {
                    try bson.skip_value(bytes, &idx, tag);
                }
            } else {
                try collect_from_value_bytes(gpa, bytes, &idx, tag, rest, out, depth + 1);
            }
        } else {
            try bson.skip_value(bytes, &idx, tag);
        }
    }
}

fn collect_from_value_bytes(
    gpa: std.mem.Allocator,
    bytes: []const u8,
    idx: *usize,
    tag: u8,
    path: []const u8,
    out: *std.ArrayListUnmanaged(bson.Value),
    depth: usize,
) QueryError!void {
    if (depth > 8) {
        try bson.skip_value(bytes, idx, tag);
        return;
    }
    switch (tag) {
        0x03 => {
            const start = idx.*;
            try collect_values_bytes(gpa, bytes[start..], path, out, depth);
            idx.* = start + std.mem.readInt(u32, bytes[start..][0..4], .little);
        },
        0x04 => {
            const start = idx.*;
            const total: u32 = std.mem.readInt(u32, bytes[start..][0..4], .little);
            const array_end = start + total;
            var pit = std.mem.splitScalar(u8, path, '.');
            const seg = pit.next() orelse return;
            if (std.fmt.parseInt(usize, seg, 10)) |aidx| {
                var e: usize = 0;
                var a = start + 4;
                while (a < array_end - 1 and bytes[a] != 0) {
                    const atag = bytes[a];
                    a += 1;
                    _ = bson.element_key(bytes, &a) orelse return;
                    if (e == aidx) {
                        const rest = pit.rest();
                        if (rest.len == 0) {
                            if (depth < 8) {
                                try out.append(gpa, try bson.read_value(gpa, bytes, &a, atag));
                            } else {
                                try bson.skip_value(bytes, &a, atag);
                            }
                        } else {
                            try collect_from_value_bytes(gpa, bytes, &a, atag, rest, out, depth + 1);
                        }
                        break;
                    }
                    try bson.skip_value(bytes, &a, atag);
                    e += 1;
                }
            } else |_| {
                // Multikey semantics: descend into nested documents.
                var a = start + 4;
                while (a < array_end - 1 and bytes[a] != 0) {
                    const atag = bytes[a];
                    a += 1;
                    _ = bson.element_key(bytes, &a) orelse return;
                    if (atag == 0x03) {
                        const dstart = a;
                        try collect_values_bytes(gpa, bytes[dstart..], path, out, depth);
                    }
                    try bson.skip_value(bytes, &a, atag);
                }
            }
            idx.* = array_end;
        },
        else => try bson.skip_value(bytes, idx, tag),
    }
}

/// The query operators, resolved from their names once per filter field
/// instead of re-comparing strings for every candidate document.
const Op = enum {
    eq,
    ne,
    gt,
    gte,
    lt,
    lte,
    in,
    nin,
    exists,
    regex,
    options,
    not,
    size,
    all,
    elem_match,
    type,
    mod,
    /// Not an implemented operator; matches nothing.
    unknown,
};

const op_names = std.StaticStringMap(Op).initComptime(.{
    .{ "$eq", .eq },
    .{ "$ne", .ne },
    .{ "$gt", .gt },
    .{ "$gte", .gte },
    .{ "$lt", .lt },
    .{ "$lte", .lte },
    .{ "$in", .in },
    .{ "$nin", .nin },
    .{ "$exists", .exists },
    .{ "$regex", .regex },
    .{ "$options", .options },
    .{ "$not", .not },
    .{ "$size", .size },
    .{ "$all", .all },
    .{ "$elemMatch", .elem_match },
    .{ "$type", .type },
    .{ "$mod", .mod },
});

/// The BSON type a `$type` alias names. mongod's table; the numbers are the
/// tag bytes. `minKey` is -1, which this file stores as 0xFF, and `maxKey` is
/// 127.
const type_aliases = std.StaticStringMap(i32).initComptime(.{
    .{ "minKey", -1 },              .{ "double", 1 },      .{ "string", 2 },
    .{ "object", 3 },               .{ "array", 4 },       .{ "binData", 5 },
    .{ "undefined", 6 },            .{ "objectId", 7 },    .{ "bool", 8 },
    .{ "date", 9 },                 .{ "null", 10 },       .{ "regex", 11 },
    .{ "dbPointer", 12 },           .{ "javascript", 13 }, .{ "symbol", 14 },
    .{ "javascriptWithScope", 15 }, .{ "int", 16 },        .{ "timestamp", 17 },
    .{ "long", 18 },                .{ "decimal", 19 },    .{ "maxKey", 127 },
});

/// `"number"` is the only alias that is not a single type: it stands for every
/// numeric type, decimal included.
const numeric_type_codes = [_]i32{ 1, 16, 18, 19 };

fn type_code_valid(code: i32) bool {
    if (code == -1 or code == 127) return true;
    return code >= 1 and code <= 19;
}

/// Whether a value is of the BSON type `code`. The tag byte is the code, read
/// as signed so MinKey is -1.
fn value_has_type(v: bson.Value, code: i32) bool {
    const tag: i32 = switch (v.type_tag()) {
        0xFF => -1,
        else => |t| t,
    };
    return tag == code;
}

/// Every type an operand names: one alias, one code, or an array of either.
/// Reads the operand the same way the validator walked it, so a `$type` that
/// passed validation cannot be misread here.
fn matches_any_type(operand: bson.Value, v: bson.Value) bool {
    switch (operand) {
        .array => |members| {
            for (members) |m| if (matches_any_type(m, v)) return true;
            return false;
        },
        .string => |name| {
            if (std.mem.eql(u8, name, "number")) {
                for (numeric_type_codes) |c| if (value_has_type(v, c)) return true;
                return false;
            }
            const code = type_aliases.get(name) orelse return false;
            return value_has_type(v, code);
        },
        else => {
            if (!operand.is_number()) return false;
            return value_has_type(v, @intFromFloat(operand.as_f128()));
        },
    }
}

fn parse_op(name: []const u8) Op {
    return op_names.get(name) orelse .unknown;
}

fn match_operator(
    gpa: std.mem.Allocator,
    op: Op,
    value: bson.Value,
    actuals_at_path: []const bson.Value,
    regex_options: []const u8,
    absent: bool,
) QueryError!bool {
    if (absent and equality_family(op)) {
        // Re-entered with `absent` cleared, so this cannot recur past one level.
        const on_values = try match_operator(gpa, op, value, actuals_at_path, regex_options, false);
        const on_null = try match_operator(gpa, op, value, &missing_as_null, regex_options, false);
        return switch (absent_null_combines(op)) {
            .any => on_values or on_null,
            .all => on_values and on_null,
        };
    }
    const actuals = actuals_at_path;
    if (op == .eq) {
        for (actuals) |a| if (bson.compare(a, value) == .eq) return true;
        return false;
    }
    if (op == .ne) {
        for (actuals) |a| if (bson.compare(a, value) == .eq) return false;
        return true;
    }
    if (op == .gt or op == .gte or op == .lt or op == .lte) {
        // MinKey and MaxKey bound the order instead of belonging to a type
        // bracket: mongod compares them against every type, so
        // `{a: {$gte: MinKey()}}` means "a field of any type".
        const bracketed = !(value == .min_key or value == .max_key);
        const operand_nan = bson.is_nan(value);
        for (actuals) |a| {
            // A comparison is limited to the operand's type bracket. Without
            // this, `{a: {$lt: 5}}` matched `{a: null}` and `{a: []}`, and
            // `{a: {$lte: null}}` matched almost everything: the canonical order
            // is total over all types, and the operators are not.
            if (bracketed and !bson.same_bracket(a, value)) continue;
            // IEEE semantics, not the canonical order: every inequality against
            // NaN is false, and only `$lte`/`$gte` match a stored NaN because
            // they include equality. `compare` ranks NaN as a number (above
            // the rest in this file's order), so the check must be here.
            if (operand_nan or bson.is_nan(a)) {
                if ((op == .lte or op == .gte) and operand_nan and bson.is_nan(a)) return true;
                continue;
            }
            const o = bson.compare(a, value);
            const hit = switch (op) {
                .gt => o == .gt,
                .gte => o != .lt,
                .lt => o == .lt,
                .lte => o != .gt,
                else => unreachable,
            };
            if (hit) return true;
        }
        return false;
    }
    if (op == .type) {
        for (actuals) |a| if (matches_any_type(value, a)) return true;
        return false;
    }
    if (op == .mod) {
        // Validated: exactly two numbers, divisor non-zero. Both sides are
        // truncated toward zero first (mongod matches `1.5` against `[2, 1]`),
        // and the remainder takes the sign of the dividend, as C's `%` and
        // Zig's `@rem` do.
        const divisor: i64 = @intFromFloat(@trunc(value.array[0].as_f128()));
        const remainder: i64 = @intFromFloat(@trunc(value.array[1].as_f128()));
        for (actuals) |a| {
            if (!a.is_number()) continue;
            const f = a.as_f128();
            // Outside i64, truncation is meaningless and no result here would
            // agree with mongod, so the value does not match.
            if (!(f > -9.2e18 and f < 9.2e18)) continue;
            const n: i64 = @intFromFloat(@trunc(f));
            if (@rem(n, divisor) == remainder) return true;
        }
        return false;
    }
    if (op == .in or op == .nin) {
        const members = switch (value) {
            .array => |arr| arr,
            else => return false,
        };
        const want_in = op == .in;
        for (actuals) |a| {
            for (members) |m| {
                if (bson.compare(a, m) == .eq) return want_in;
                // A regex member matches by pattern, as in mongod.
                if (m == .regex and a == .string) {
                    const r = m.regex;
                    if (try regex_match(gpa, r.pattern, r.options, a.string)) return want_in;
                }
            }
        }
        return !want_in;
    }
    if (op == .exists) {
        const want = switch (value) {
            .bool => |b| b,
            else => return false,
        };
        return (actuals.len > 0) == want;
    }
    if (op == .regex) {
        // A driver sends `{$regex: /x/i}` as a BSON regular expression with
        // its own flags; a `$options` next to it takes precedence.
        var flags = regex_options;
        const pattern = switch (value) {
            .string => |s| s,
            .regex => |r| blk: {
                if (flags.len == 0) flags = r.options;
                break :blk r.pattern;
            },
            .doc => |pairs| blk: {
                const pat = bson.get_pair(pairs, "$regex") orelse return false;
                break :blk switch (pat) {
                    .string => |s| s,
                    else => return false,
                };
            },
            else => return false,
        };
        for (actuals) |a| {
            if (a == .string and try regex_match(gpa, pattern, flags, a.string)) return true;
        }
        return false;
    }
    if (op == .not) {
        const pairs = is_operator_doc(value) orelse {
            // $not with a bare value behaves like $ne: "not equal to this
            // regex or value".
            if (value == .string) {
                for (actuals) |a| {
                    if (a != .string) continue;
                    if (try regex_match(gpa, value.string, "", a.string)) return false;
                }
                return true;
            }
            return false;
        };
        for (pairs) |p| {
            if (try match_operator(gpa, parse_op(p.key), p.value, actuals, regex_options, absent)) return false;
        }
        return true;
    }
    if (op == .size) {
        const want = switch (value) {
            .int32 => |i| i,
            .int64 => |i| @as(i32, @intCast(i)),
            else => return false,
        };
        for (actuals) |a| {
            if (a == .array and a.array.len == @as(usize, @intCast(want))) return true;
        }
        return false;
    }
    if (op == .all) {
        const members = switch (value) {
            .array => |arr| arr,
            else => return false,
        };
        outer: for (members) |m| {
            for (actuals) |a| {
                if (a == .array) {
                    for (a.array) |elem| {
                        if (bson.compare(elem, m) == .eq) continue :outer;
                    }
                }
            }
            return false;
        }
        return true;
    }
    if (op == .elem_match) {
        const operand = switch (value) {
            .doc => |pairs| pairs,
            else => return false,
        };
        const all_operators = all_operator_keys(operand);
        for (actuals) |a| {
            if (a != .array) continue;
            for (a.array) |elem| {
                if (all_operators) {
                    var single: [1]bson.Value = .{elem};
                    var ok = true;
                    for (operand) |p| {
                        if (!try match_operator(gpa, parse_op(p.key), p.value, single[0..], "", false)) {
                            ok = false;
                            break;
                        }
                    }
                    if (ok) return true;
                } else {
                    switch (elem) {
                        .doc => |pairs| {
                            if (try matches(gpa, &.{ .arena = undefined, .pairs = operand }, &.{ .arena = undefined, .pairs = pairs })) return true;
                        },
                        else => {},
                    }
                }
            }
        }
        return false;
    }
    return false;
}

/// Collect values reachable at `path` (dot-separated), descending into
/// documents and, per MongoDB multikey semantics, into arrays of documents.
/// Appends into `out`; returns OutOfMemory if the allocator fails. Public
/// because index entry generation must mirror field_matches exactly
/// (src/index.zig).
pub fn collect_values(
    gpa: std.mem.Allocator,
    pairs: []const bson.Pair,
    path: []const u8,
    out: *std.ArrayListUnmanaged(bson.Value),
    depth: usize,
) QueryError!void {
    var it = std.mem.splitScalar(u8, path, '.');
    const first = it.next() orelse return;

    for (pairs) |p| {
        if (!std.mem.eql(u8, p.key, first)) continue;
        const rest = it.rest();
        if (rest.len == 0) {
            if (depth < 8) {
                try out.append(gpa, p.value);
            }
        } else {
            try collect_from_value(gpa, p.value, rest, out, depth + 1);
        }
    }
}

fn collect_from_value(
    gpa: std.mem.Allocator,
    v: bson.Value,
    path: []const u8,
    out: *std.ArrayListUnmanaged(bson.Value),
    depth: usize,
) QueryError!void {
    if (depth > 8) return;
    switch (v) {
        .doc => |pairs| try collect_values(gpa, pairs, path, out, depth),
        .array => |items| {
            // Numeric first segment: address an element by index ("tags.0").
            var pit = std.mem.splitScalar(u8, path, '.');
            const seg = pit.next() orelse return;
            if (std.fmt.parseInt(usize, seg, 10)) |idx| {
                if (idx < items.len) {
                    const rest = pit.rest();
                    if (rest.len == 0) {
                        if (depth < 8) try out.append(gpa, items[idx]);
                    } else {
                        try collect_from_value(gpa, items[idx], rest, out, depth + 1);
                    }
                }
                return;
            } else |_| {}
            // Multikey semantics: descend into nested documents of the array.
            for (items) |item| {
                switch (item) {
                    .doc => try collect_values(gpa, item.doc, path, out, depth),
                    else => {},
                }
            }
        },
        else => return,
    }
}

// ---------------------------------------------------------------------------
// Regex: the PCRE subset this server answers exactly
// ---------------------------------------------------------------------------
//
// Literals, `.`, `[...]` (ranges, negation, escapes), `\d \w \s \D \W \S`,
// `\t \n \r \f \v`, escaped punctuation, `^` and `$`, groups with `|` at any
// level, and `* + ?` on any atom, including lazy forms (a yes/no match cannot
// tell them apart). Options `i`, `m`, `s` and `u`. Anything else is refused by
// `regex_refusal` before a filter runs (amendment A6). Unsupported syntax used
// to be read as literal bytes, so `/\d+/` matched "ddd" and `/cat|dog/`
// matched nothing.
//
// The matcher is a Pike VM: one pass over the text, carrying the set of live
// program positions. Nothing backtracks, so a match costs at most
// text x program steps and the stack does not grow with the pattern. The
// backtracking matcher it replaced took seconds on a 27-byte string, and a
// 200 KB pattern overflowed the stack and crashed the server.

/// mongod's limit on a pattern's length.
pub const regex_max_len = 32764;
/// Thread steps one match may take. Ordinary patterns finish in microseconds;
/// the limit stops a 32 KB pattern against a 16 MB string, which would
/// otherwise take hours. PCRE stops at a similar amount of work.
pub const regex_step_limit = 10_000_000;
/// Maximum group nesting depth: compiling groups is the only recursion here.
const regex_max_depth = 256;

const RegexInst = union(enum) {
    byte: u8,
    set: u32,
    split: [2]u32,
    jmp: u32,
    bol,
    eol,
    match,
};

const ByteSet = std.StaticBitSet(256);

const RegexFlags = struct {
    case_insensitive: bool = false,
    multiline: bool = false,
    dot_all: bool = false,
};

/// Null for an option this engine does not implement.
fn regex_flags(options: []const u8) ?RegexFlags {
    var flags: RegexFlags = .{};
    for (options) |o| switch (o) {
        'i' => flags.case_insensitive = true,
        'm' => flags.multiline = true,
        's' => flags.dot_all = true,
        'u' => {}, // UTF-8 mode: mongod's default, and bytes are what is compared.
        else => return null,
    };
    return flags;
}

const no_exit = std.math.maxInt(u32);

/// Two passes over one pattern: the first only counts (`insts == null`), so the
/// second can write into exactly-sized buffers and cannot fail on memory.
const RegexCompiler = struct {
    pattern: []const u8,
    flags: RegexFlags,
    i: usize = 0,
    insts: ?[]RegexInst = null,
    sets: ?[]ByteSet = null,
    inst_count: u32 = 0,
    set_count: u32 = 0,
    /// The construct the pattern was refused over.
    refused: []const u8 = "",

    fn unsupported(self: *RegexCompiler, what: []const u8) error{Unsupported} {
        self.refused = what;
        return error.Unsupported;
    }

    fn emit(self: *RegexCompiler, inst: RegexInst) u32 {
        const pc = self.inst_count;
        if (self.insts) |insts| insts[pc] = inst;
        self.inst_count += 1;
        return pc;
    }

    fn patch(self: *RegexCompiler, pc: u32, inst: RegexInst) void {
        if (self.insts) |insts| insts[pc] = inst;
    }

    fn emit_set(self: *RegexCompiler, set: ByteSet) void {
        if (self.sets) |sets| sets[self.set_count] = set;
        _ = self.emit(.{ .set = self.set_count });
        self.set_count += 1;
    }

    fn compile(self: *RegexCompiler) error{Unsupported}!void {
        try self.alternation(0);
        if (self.i < self.pattern.len) return self.unsupported("an unmatched )");
        _ = self.emit(.match);
    }

    /// Branches separated by `|`, each entered through its own split. The exit
    /// jumps are chained through their own targets until the end is known.
    fn alternation(self: *RegexCompiler, depth: usize) error{Unsupported}!void {
        if (depth > regex_max_depth) return self.unsupported("groups nested deeper than 256");
        var last_exit: u32 = no_exit;
        while (true) {
            const fork = self.emit(.{ .jmp = 0 });
            try self.sequence(depth);
            if (self.i < self.pattern.len and self.pattern[self.i] == '|') {
                self.i += 1;
                last_exit = self.emit(.{ .jmp = last_exit });
                self.patch(fork, .{ .split = .{ fork + 1, self.inst_count } });
            } else {
                self.patch(fork, .{ .jmp = fork + 1 });
                break;
            }
        }
        const insts = self.insts orelse return;
        var exit = last_exit;
        while (exit != no_exit) {
            const next = insts[exit].jmp;
            insts[exit] = .{ .jmp = self.inst_count };
            exit = next;
        }
    }

    fn sequence(self: *RegexCompiler, depth: usize) error{Unsupported}!void {
        while (self.i < self.pattern.len) {
            const c = self.pattern[self.i];
            if (c == '|' or c == ')') return;
            const entry = self.emit(.{ .jmp = 0 });
            const assertion = try self.atom(depth);
            try self.quantify(entry, assertion);
        }
    }

    fn quantify(self: *RegexCompiler, entry: u32, assertion: bool) error{Unsupported}!void {
        const p = self.pattern;
        if (self.i < p.len and p[self.i] == '{') return self.unsupported("{n,m}");
        if (self.i >= p.len or !is_quantifier(p[self.i])) {
            self.patch(entry, .{ .jmp = entry + 1 });
            return;
        }
        if (assertion) return self.unsupported("a quantifier on ^ or $");
        const q = p[self.i];
        self.i += 1;
        if (self.i < p.len and p[self.i] == '?') {
            self.i += 1;
        } else if (self.i < p.len and p[self.i] == '+') {
            return self.unsupported("a possessive quantifier");
        }
        if (self.i < p.len and (is_quantifier(p[self.i]) or p[self.i] == '{')) {
            return self.unsupported("a quantifier with nothing to repeat");
        }
        const end = self.inst_count;
        switch (q) {
            '*' => {
                self.patch(entry, .{ .split = .{ entry + 1, end + 1 } });
                _ = self.emit(.{ .jmp = entry });
            },
            '+' => {
                self.patch(entry, .{ .jmp = entry + 1 });
                _ = self.emit(.{ .split = .{ entry + 1, end + 1 } });
            },
            '?' => self.patch(entry, .{ .split = .{ entry + 1, end } }),
            else => unreachable,
        }
    }

    /// True when the atom was an assertion, which nothing may quantify.
    fn atom(self: *RegexCompiler, depth: usize) error{Unsupported}!bool {
        const p = self.pattern;
        const c = p[self.i];
        self.i += 1;
        switch (c) {
            '(' => {
                if (self.i < p.len and p[self.i] == '?') return self.unsupported("(?...)");
                try self.alternation(depth + 1);
                if (self.i >= p.len) return self.unsupported("an unclosed (");
                self.i += 1;
            },
            '*', '+', '?' => return self.unsupported("a quantifier with nothing to repeat"),
            '{' => return self.unsupported("{n,m}"),
            '^' => {
                _ = self.emit(.bol);
                return true;
            },
            '$' => {
                _ = self.emit(.eol);
                return true;
            },
            '.' => {
                var set: ByteSet = .full;
                if (!self.flags.dot_all) set.unset('\n');
                self.emit_set(set);
            },
            '[' => self.emit_set(try self.class()),
            '\\' => {
                if (self.i >= p.len) return self.unsupported("a trailing \\");
                const e = p[self.i];
                self.i += 1;
                if (shorthand(e)) |set| {
                    self.emit_set(set);
                } else {
                    const escape = p[self.i - 2 .. self.i];
                    const b = escaped_byte(e) orelse return self.unsupported(escape);
                    _ = self.emit(.{ .byte = b });
                }
            },
            else => _ = self.emit(.{ .byte = c }),
        }
        return false;
    }

    /// The body of `[...]`, with `self.i` just past the `[`.
    fn class(self: *RegexCompiler) error{Unsupported}!ByteSet {
        const p = self.pattern;
        var set: ByteSet = .empty;
        var negated = false;
        if (self.i < p.len and p[self.i] == '^') {
            negated = true;
            self.i += 1;
        }
        var first = true;
        while (true) {
            if (self.i >= p.len) return self.unsupported("an unclosed [");
            const c = p[self.i];
            if (c == ']' and !first) {
                self.i += 1;
                break;
            }
            first = false;
            if (c == '[' and self.i + 1 < p.len and p[self.i + 1] == ':') {
                return self.unsupported("[:class:]");
            }
            self.i += 1;
            var lo = c;
            if (c == '\\') {
                if (self.i >= p.len) return self.unsupported("a trailing \\");
                const e = p[self.i];
                self.i += 1;
                if (shorthand(e)) |s| {
                    set.setUnion(s);
                    continue;
                }
                const escape = p[self.i - 2 .. self.i];
                lo = escaped_byte(e) orelse return self.unsupported(escape);
            }
            if (self.i + 1 < p.len and p[self.i] == '-' and p[self.i + 1] != ']') {
                self.i += 1;
                var hi = p[self.i];
                self.i += 1;
                if (hi == '\\') {
                    if (self.i >= p.len) return self.unsupported("a trailing \\");
                    self.i += 1;
                    const escape = p[self.i - 2 .. self.i];
                    hi = escaped_byte(escape[1]) orelse return self.unsupported(escape);
                }
                if (hi < lo) return self.unsupported("a range out of order");
                set.setRangeValue(.{ .start = lo, .end = @as(usize, hi) + 1 }, true);
            } else {
                set.set(lo);
            }
        }
        if (self.flags.case_insensitive) {
            var letter: u8 = 'a';
            while (letter <= 'z') : (letter += 1) {
                const upper = std.ascii.toUpper(letter);
                if (set.isSet(letter) or set.isSet(upper)) {
                    set.set(letter);
                    set.set(upper);
                }
            }
        }
        if (negated) set.toggleAll();
        return set;
    }
};

fn is_quantifier(c: u8) bool {
    return c == '*' or c == '+' or c == '?';
}

/// `\d \w \s` and their complements, as PCRE defines them over ASCII.
fn shorthand(e: u8) ?ByteSet {
    var set: ByteSet = .empty;
    switch (std.ascii.toLower(e)) {
        'd' => set.setRangeValue(.{ .start = '0', .end = '9' + 1 }, true),
        'w' => {
            set.setRangeValue(.{ .start = '0', .end = '9' + 1 }, true);
            set.setRangeValue(.{ .start = 'a', .end = 'z' + 1 }, true);
            set.setRangeValue(.{ .start = 'A', .end = 'Z' + 1 }, true);
            set.set('_');
        },
        's' => for (" \t\n\x0b\x0c\r") |b| set.set(b),
        else => return null,
    }
    if (std.ascii.isUpper(e)) set.toggleAll();
    return set;
}

/// The byte an escape stands for, or null for an escape this engine does not
/// implement (`\b`, back-references, `\x`, `\p`, ...).
fn escaped_byte(e: u8) ?u8 {
    return switch (e) {
        't' => '\t',
        'n' => '\n',
        'r' => '\r',
        'f' => 0x0c,
        'v' => 0x0b,
        else => if (std.ascii.isAlphanumeric(e)) null else e,
    };
}

/// Null when this engine matches `pattern` exactly; otherwise the
/// unsupported construct, which the filter is refused for.
pub fn regex_refusal(pattern: []const u8, options: []const u8) ?[]const u8 {
    if (pattern.len > regex_max_len) return "a pattern longer than 32764 bytes";
    const flags = regex_flags(options) orelse return "an option other than i, m, s and u";
    var sizing: RegexCompiler = .{ .pattern = pattern, .flags = flags };
    sizing.compile() catch return sizing.refused;
    return null;
}

/// Whether `pattern` matches anywhere in `text`. A pattern `regex_refusal`
/// rejects matches nothing; validation stops such patterns earlier.
pub fn regex_match(
    gpa: std.mem.Allocator,
    pattern: []const u8,
    options: []const u8,
    text: []const u8,
) error{ OutOfMemory, RegexTooComplex }!bool {
    if (pattern.len > regex_max_len) return false;
    const flags = regex_flags(options) orelse return false;
    var sizing: RegexCompiler = .{ .pattern = pattern, .flags = flags };
    sizing.compile() catch return false;
    const n: usize = sizing.inst_count;

    // Small programs, nearly all of them, never use the allocator.
    var stack_bytes: [16 * 1024]u8 align(16) = undefined;
    var fixed: std.heap.FixedBufferAllocator = .init(&stack_bytes);
    const need = n * @sizeOf(RegexInst) + sizing.set_count * @sizeOf(ByteSet) +
        (5 * n + 1) * @sizeOf(u32) + 64;
    const alloc = if (need <= stack_bytes.len) fixed.allocator() else gpa;

    const insts = try alloc.alloc(RegexInst, n);
    defer alloc.free(insts);
    const sets = try alloc.alloc(ByteSet, sizing.set_count);
    defer alloc.free(sets);
    var program: RegexCompiler = .{
        .pattern = pattern,
        .flags = flags,
        .insts = insts,
        .sets = sets,
    };
    program.compile() catch unreachable; // the sizing pass accepted it
    const scratch = try alloc.alloc(u32, 5 * n + 1);
    defer alloc.free(scratch);
    return regex_run(insts, sets, flags, text, scratch);
}

/// The Pike VM: `scratch` holds the current and next thread lists, a
/// generation mark per instruction, and the follow stack.
fn regex_run(
    insts: []const RegexInst,
    sets: []const ByteSet,
    flags: RegexFlags,
    text: []const u8,
    scratch: []u32,
) error{RegexTooComplex}!bool {
    const n = insts.len;
    var current = scratch[0..n];
    var next = scratch[n .. 2 * n];
    const mark = scratch[2 * n .. 3 * n];
    const stack = scratch[3 * n ..];
    @memset(mark, 0);
    var vm: RegexVm = .{
        .insts = insts,
        .flags = flags,
        .text = text,
        .mark = mark,
        .stack = stack,
    };

    var generation: u32 = 1;
    var current_len: usize = 0;
    if (vm.follow(current, &current_len, 0, 0, generation)) return true;
    var steps: usize = 0;
    for (text, 0..) |c, pos| {
        steps += current_len + 1;
        if (steps > regex_step_limit) return error.RegexTooComplex;
        generation += 1;
        var next_len: usize = 0;
        for (current[0..current_len]) |pc| {
            const consumes = switch (insts[pc]) {
                .byte => |b| chars_eq(b, c, flags.case_insensitive),
                .set => |s| sets[s].isSet(c),
                else => unreachable,
            };
            if (consumes and vm.follow(next, &next_len, pc + 1, pos + 1, generation)) return true;
        }
        // Unanchored: a new attempt starts at every position.
        if (vm.follow(next, &next_len, 0, pos + 1, generation)) return true;
        std.mem.swap([]u32, &current, &next);
        current_len = next_len;
    }
    return false;
}

const RegexVm = struct {
    insts: []const RegexInst,
    flags: RegexFlags,
    text: []const u8,
    mark: []u32,
    stack: []u32,

    /// Add every consuming instruction reachable from `start` without
    /// consuming. True when that reaches `match`. Each instruction is visited
    /// once per generation and pushes at most two, which bounds the stack.
    fn follow(
        vm: *RegexVm,
        list: []u32,
        len: *usize,
        start: u32,
        pos: usize,
        generation: u32,
    ) bool {
        var top: usize = 0;
        vm.stack[top] = start;
        top += 1;
        while (top > 0) {
            top -= 1;
            const pc = vm.stack[top];
            if (vm.mark[pc] == generation) continue;
            vm.mark[pc] = generation;
            switch (vm.insts[pc]) {
                .jmp => |to| {
                    vm.stack[top] = to;
                    top += 1;
                },
                .split => |to| {
                    vm.stack[top] = to[1];
                    vm.stack[top + 1] = to[0];
                    top += 2;
                },
                .bol => if (vm.at_line_start(pos)) {
                    vm.stack[top] = pc + 1;
                    top += 1;
                },
                .eol => if (vm.at_line_end(pos)) {
                    vm.stack[top] = pc + 1;
                    top += 1;
                },
                .match => return true,
                .byte, .set => {
                    list[len.*] = pc;
                    len.* += 1;
                },
            }
        }
        return false;
    }

    fn at_line_start(vm: *const RegexVm, pos: usize) bool {
        return pos == 0 or (vm.flags.multiline and vm.text[pos - 1] == '\n');
    }

    /// PCRE's `$`: the end, a newline that ends the text, or, under `m`, any
    /// newline.
    fn at_line_end(vm: *const RegexVm, pos: usize) bool {
        const text = vm.text;
        if (pos == text.len) return true;
        if (text[pos] != '\n') return false;
        return vm.flags.multiline or pos + 1 == text.len;
    }
};

fn chars_eq(a: u8, b: u8, ci: bool) bool {
    if (ci) return std.ascii.toLower(a) == std.ascii.toLower(b);
    return a == b;
}

// ---------------------------------------------------------------------------
// Sort
// ---------------------------------------------------------------------------

pub const SortKey = struct {
    path: []const u8,
    descending: bool,
};

/// The first value `collect_values` would append at `path`, or null when it
/// would append none. Same traversal, order and depth cutoff, but it stops at
/// the first hit instead of building a list.
///
/// Sorting reads only element 0 of the collected list, so building the whole
/// list cost one allocation per document per sort key.
pub fn first_value_at(pairs: []const bson.Pair, path: []const u8, depth: usize) ?bson.Value {
    var it = std.mem.splitScalar(u8, path, '.');
    const first = it.next() orelse return null;
    const rest = it.rest();

    for (pairs) |p| {
        if (!std.mem.eql(u8, p.key, first)) continue;
        if (rest.len == 0) {
            if (depth < 8) return p.value;
        } else {
            if (first_from_value(p.value, rest, depth + 1)) |v| return v;
        }
    }
    return null;
}

fn first_from_value(v: bson.Value, path: []const u8, depth: usize) ?bson.Value {
    if (depth > 8) return null;
    switch (v) {
        .doc => |pairs| return first_value_at(pairs, path, depth),
        .array => |items| {
            var pit = std.mem.splitScalar(u8, path, '.');
            const seg = pit.next() orelse return null;
            if (std.fmt.parseInt(usize, seg, 10)) |idx| {
                if (idx >= items.len) return null;
                const rest = pit.rest();
                if (rest.len == 0) {
                    if (depth < 8) return items[idx];
                    return null;
                }
                return first_from_value(items[idx], rest, depth + 1);
            } else |_| {}
            for (items) |item| {
                switch (item) {
                    .doc => if (first_value_at(item.doc, path, depth)) |x| return x,
                    else => {},
                }
            }
            return null;
        },
        else => return null,
    }
}

/// A document paired with the one value per sort key the comparator reads.
const SortedDoc = struct {
    doc: *const bson.Document,
    /// `keys.len` values; a path that yields nothing sorts as null.
    vals: []const bson.Value,
};

const SortCtx = struct {
    keys: []const SortKey,
    fn less(ctx: @This(), a: SortedDoc, b: SortedDoc) bool {
        for (ctx.keys, 0..) |k, ki| {
            const o = bson.compare(a.vals[ki], b.vals[ki]);
            if (o != .eq) return if (k.descending) o == .gt else o == .lt;
        }
        return false;
    }
};

/// Pull each document's sort-key values into one flat allocation, so the
/// comparator is pure and cannot fail.
fn decorate(
    arena: std.mem.Allocator,
    docs: []*const bson.Document,
    keys: []const SortKey,
) QueryError![]SortedDoc {
    const entries = try arena.alloc(SortedDoc, docs.len);
    const flat = try arena.alloc(bson.Value, docs.len * keys.len);
    for (docs, 0..) |d, i| {
        const vals = flat[i * keys.len ..][0..keys.len];
        for (keys, 0..) |k, ki| {
            vals[ki] = first_value_at(d.pairs, k.path, 0) orelse .null;
        }
        entries[i] = .{ .doc = d, .vals = vals };
    }
    return entries;
}

/// Sort `docs` in place by `keys`.
pub fn sort_docs(
    arena: std.mem.Allocator,
    docs: []*const bson.Document,
    keys: []const SortKey,
) QueryError!void {
    if (keys.len == 0 or docs.len < 2) return;
    const entries = try decorate(arena, docs, keys);
    std.mem.sort(SortedDoc, entries, SortCtx{ .keys = keys }, SortCtx.less);
    for (entries, 0..) |e, i| docs[i] = e.doc;
}

/// Place the `k` smallest documents by `keys`, in order, at the front of
/// `docs`. `docs[k..]` is left in unspecified order; callers must read only
/// the first `k`.
///
/// Sorting a whole collection to return one page costs n log n comparisons
/// and discards almost all of the result. This keeps a k-element max-heap
/// instead: one comparison against the root per document, and only the
/// kept documents are ordered.
pub fn sort_docs_top_k(
    arena: std.mem.Allocator,
    docs: []*const bson.Document,
    keys: []const SortKey,
    k: usize,
) QueryError!void {
    if (keys.len == 0 or docs.len < 2) return;
    if (k == 0) return;
    if (k >= docs.len) return sort_docs(arena, docs, keys);

    const entries = try decorate(arena, docs, keys);
    const ctx = SortCtx{ .keys = keys };

    // Max-heap over the first k: the root is the worst of the best so far.
    var i = k / 2;
    while (i > 0) {
        i -= 1;
        sift_down(entries[0..k], i, ctx);
    }
    // A document better than the root replaces it; a worse one is dropped
    // after one comparison.
    for (entries[k..]) |e| {
        if (!ctx.less(e, entries[0])) continue;
        entries[0] = e;
        sift_down(entries[0..k], 0, ctx);
    }
    // Drain the heap back to front, which leaves entries[0..k] ascending.
    var end = k;
    while (end > 1) {
        end -= 1;
        const tmp = entries[0];
        entries[0] = entries[end];
        entries[end] = tmp;
        sift_down(entries[0..end], 0, ctx);
    }

    for (entries[0..k], 0..) |e, j| docs[j] = e.doc;
}

/// Restore the max-heap property at `root` over `heap`.
fn sift_down(heap: []SortedDoc, root: usize, ctx: SortCtx) void {
    var parent = root;
    while (true) {
        const left = parent * 2 + 1;
        if (left >= heap.len) return;
        const right = left + 1;
        // The larger child under `less`, i.e. the one that must rise.
        var largest = left;
        if (right < heap.len and ctx.less(heap[left], heap[right])) largest = right;
        if (!ctx.less(heap[parent], heap[largest])) return;
        const tmp = heap[parent];
        heap[parent] = heap[largest];
        heap[largest] = tmp;
        parent = largest;
    }
}

// ---------------------------------------------------------------------------
// Projection
// ---------------------------------------------------------------------------

pub const ProjectionError = std.mem.Allocator.Error;

/// Apply a projection document, writing the resulting pairs into `out`, which
/// should use the caller's arena so strings are owned.
pub fn project(
    arena: std.mem.Allocator,
    doc: *const bson.Document,
    proj: *const bson.Document,
    out: *std.ArrayListUnmanaged(bson.Pair),
) ProjectionError!void {
    var inclusion: ?bool = null;
    var non_id_count: usize = 0;
    for (proj.pairs) |p| {
        if (std.mem.eql(u8, p.key, "_id")) continue;
        non_id_count += 1;
        const flag = truthy(p.value);
        inclusion = if (inclusion == null) flag else inclusion;
    }

    // With no other field named, `_id`'s flag decides the projection kind:
    // `{_id: 0}` drops `_id` and keeps everything else, `{_id: 1}` keeps only
    // `_id`. The old rule ("no non-`_id` field means exclusion") read the
    // second as an exclusion and returned every field except `_id`. An empty
    // projection excludes nothing and returns the whole document.
    const include = blk: {
        if (non_id_count > 0) break :blk (inclusion orelse true);
        if (bson.get_pair(proj.pairs, "_id")) |idv| break :blk truthy(idv);
        break :blk false;
    };
    if (include) {
        // Inclusion list: _id unless excluded, plus listed paths.
        var include_id = true;
        if (bson.get_pair(proj.pairs, "_id")) |idv| {
            include_id = truthy(idv);
        }
        if (include_id) {
            if (bson.get_pair(doc.pairs, "_id")) |idv| {
                try out.append(arena, .{ .key = "_id", .value = try bson.copy_value(arena, idv) });
            }
        }
        for (proj.pairs) |p| {
            if (std.mem.eql(u8, p.key, "_id")) continue;
            if (!truthy(p.value)) continue;
            try project_path(arena, doc.pairs, p.key, out);
        }
    } else {
        // Exclusion: copy everything except excluded paths (and _id if set).
        for (doc.pairs) |p| {
            if (std.mem.eql(u8, p.key, "_id")) {
                var excluded = false;
                if (bson.get_pair(proj.pairs, "_id")) |idv| excluded = !truthy(idv);
                if (excluded) continue;
            }
            if (is_excluded(proj, p.key)) continue;
            if (p.value == .doc and has_deeper_exclusion(proj, p.key)) {
                const filtered = try exclude_doc(arena, p.value.doc, proj, p.key);
                try out.append(arena, .{ .key = try arena.dupe(u8, p.key), .value = .{ .doc = filtered } });
            } else {
                try out.append(arena, .{ .key = try arena.dupe(u8, p.key), .value = try bson.copy_value(arena, p.value) });
            }
        }
    }
}

/// Recursively apply exclusions to a nested document given the parent path.
fn exclude_doc(
    arena: std.mem.Allocator,
    pairs: []const bson.Pair,
    proj: *const bson.Document,
    parent: []const u8,
) ProjectionError![]const bson.Pair {
    var out: std.ArrayListUnmanaged(bson.Pair) = .empty;
    errdefer out.deinit(arena);
    for (pairs) |p| {
        const full = if (parent.len > 0) try std.fmt.allocPrint(arena, "{s}.{s}", .{ parent, p.key }) else p.key;
        if (is_excluded(proj, full)) continue;
        if (p.value == .doc and has_deeper_exclusion(proj, full)) {
            const filtered = try exclude_doc(arena, p.value.doc, proj, full);
            try out.append(arena, .{ .key = try arena.dupe(u8, p.key), .value = .{ .doc = filtered } });
        } else {
            try out.append(arena, .{ .key = try arena.dupe(u8, p.key), .value = try bson.copy_value(arena, p.value) });
        }
    }
    return out.toOwnedSlice(arena);
}

fn is_excluded(proj: *const bson.Document, key: []const u8) bool {
    return bson.get_pair(proj.pairs, key) != null;
}

fn has_deeper_exclusion(proj: *const bson.Document, key: []const u8) bool {
    for (proj.pairs) |pp| {
        if (is_prefix_or_equal(key, pp.key)) return true;
    }
    return false;
}

/// MongoDB's truthiness for an option/flag value (projection flags, index
/// spec options).
pub fn truthy(v: bson.Value) bool {
    return switch (v) {
        .bool => |b| b,
        .int32 => |i| i != 0,
        .int64 => |i| i != 0,
        .double => |d| d != 0,
        else => false,
    };
}

/// Include a dotted path (e.g. "a.b.c"), creating nested documents as needed.
fn project_path(
    arena: std.mem.Allocator,
    pairs: []const bson.Pair,
    path: []const u8,
    out: *std.ArrayListUnmanaged(bson.Pair),
) ProjectionError!void {
    var it = std.mem.splitScalar(u8, path, '.');
    const first = it.next() orelse return;
    const rest = it.rest();

    // Does the doc have this top-level field?
    const field = bson.get_pair(pairs, first);
    if (rest.len == 0) {
        if (field) |f| {
            try out.append(arena, .{ .key = try arena.dupe(u8, first), .value = try bson.copy_value(arena, f) });
        }
        return;
    }
    if (field) |f| {
        switch (f) {
            .doc => |sub| {
                var nested: std.ArrayListUnmanaged(bson.Pair) = .empty;
                errdefer nested.deinit(arena);
                try project_path(arena, sub, rest, &nested);
                if (nested.items.len > 0) {
                    try out.append(arena, .{ .key = try arena.dupe(u8, first), .value = .{ .doc = try nested.toOwnedSlice(arena) } });
                }
            },
            else => {},
        }
    }
}

fn is_prefix_or_equal(prefix: []const u8, key: []const u8) bool {
    if (std.mem.eql(u8, prefix, key)) return true;
    if (prefix.len < key.len and std.mem.eql(u8, prefix, key[0..prefix.len])) {
        return key[prefix.len] == '.';
    }
    return false;
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const testing = std.testing;

fn doc_of(pairs: []const bson.Pair) bson.Document {
    return .{ .arena = undefined, .pairs = pairs };
}

test "a filter this engine cannot answer is refused, not answered with nothing" {
    // Every row here used to return `ok: 1` with an empty result through
    // `find`, `count`, `distinct`, `delete`, `update` and `$match`: a typo, a
    // malformed operand and an unsupported MongoDB operator all looked like
    // "no documents match".
    //
    // Mutation check: drop the `validate_filter` call from `refuse_filter` and
    // 22 cases of `tests/spec/operators/filters.json` go red.
    const Case = struct { what: []const u8, filter: []const bson.Pair, kind: FilterDiagnostic.Kind };
    const cases = [_]Case{
        .{ .what = "$bogus under a field", .kind = .unknown, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$bogus", .value = .{ .int32 = 1 } }} } },
        } },
        .{ .what = "$bogus at the top", .kind = .unknown_top_level, .filter = &.{
            .{ .key = "$bogus", .value = .{ .int32 = 1 } },
        } },
        // A field name among the operators is an unknown operator: the first
        // key decides what the document is, as for an update.
        .{ .what = "a field among operators", .kind = .unknown, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{
                .{ .key = "$gt", .value = .{ .int32 = 1 } },
                .{ .key = "b", .value = .{ .int32 = 2 } },
            } } },
        } },
        // `$mod` and `$type` are implemented, so the operand is refused, not
        // the operator.
        .{ .what = "$mod with one element", .kind = .mod_too_few, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{
                .{ .key = "$mod", .value = .{ .array = &.{.{ .int32 = 2 }} } },
            } } },
        } },
        .{ .what = "$mod by zero", .kind = .mod_divisor_zero, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{
                .{ .key = "$mod", .value = .{ .array = &.{ .{ .int32 = 0 }, .{ .int32 = 1 } } } },
            } } },
        } },
        .{ .what = "$type with an unknown alias", .kind = .unknown_type_alias, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{
                .{ .key = "$type", .value = .{ .string = "bogus" } },
            } } },
        } },
        .{ .what = "$type code 0", .kind = .invalid_type_code_zero, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{
                .{ .key = "$type", .value = .{ .int32 = 0 } },
            } } },
        } },
        .{ .what = "$type: []", .kind = .type_needs_one, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{
                .{ .key = "$type", .value = .{ .array = &.{} } },
            } } },
        } },
        .{ .what = "$type: true", .kind = .type_operand, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{
                .{ .key = "$type", .value = .{ .bool = true } },
            } } },
        } },
        .{ .what = "$expr at the top", .kind = .unsupported, .filter = &.{
            .{ .key = "$expr", .value = .{ .doc = &.{} } },
        } },
        .{ .what = "$and: 5", .kind = .operand_not_array, .filter = &.{
            .{ .key = "$and", .value = .{ .int32 = 5 } },
        } },
        .{ .what = "$or: []", .kind = .operand_empty_array, .filter = &.{
            .{ .key = "$or", .value = .{ .array = &.{} } },
        } },
        .{ .what = "$nor: [5]", .kind = .branch_not_document, .filter = &.{
            .{ .key = "$nor", .value = .{ .array = &.{.{ .int32 = 5 }} } },
        } },
        .{ .what = "$not: 5", .kind = .not_operand, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$not", .value = .{ .int32 = 5 } }} } },
        } },
        .{ .what = "$in: 5", .kind = .in_needs_array, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$in", .value = .{ .int32 = 5 } }} } },
        } },
        .{ .what = "$size: \"x\"", .kind = .size_needs_number, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$size", .value = .{ .string = "x" } }} } },
        } },
        .{ .what = "$regex: 5", .kind = .regex_needs_string, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$regex", .value = .{ .int32 = 5 } }} } },
        } },
        // Patterns have no order, so the comparison has no meaning.
        .{ .what = "$lt: /re/", .kind = .regex_operand, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{
                .{ .key = "$lt", .value = .{ .regex = .{ .pattern = "x", .options = "" } } },
            } } },
        } },
        // Nesting: the refusal must reach through the logical operators.
        .{ .what = "$bogus inside $or", .kind = .unknown, .filter = &.{
            .{ .key = "$or", .value = .{ .array = &.{
                .{ .doc = &.{.{ .key = "a", .value = .{ .doc = &.{
                    .{ .key = "$bogus", .value = .{ .int32 = 1 } },
                } } }} },
            } } },
        } },
        .{ .what = "$bogus inside $elemMatch", .kind = .unknown, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$elemMatch", .value = .{ .doc = &.{
                .{ .key = "$bogus", .value = .{ .int32 = 1 } },
            } } }} } },
        } },
        .{ .what = "$bogus inside $not", .kind = .unknown, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$not", .value = .{ .doc = &.{
                .{ .key = "$bogus", .value = .{ .int32 = 1 } },
            } } }} } },
        } },
    };
    for (cases) |c| {
        errdefer std.debug.print("case: {s}\n", .{c.what});
        var diag: FilterDiagnostic = .{};
        try testing.expectError(error.BadFilter, validate_filter(c.filter, &diag));
        try testing.expectEqual(c.kind, diag.kind);
    }

    // Legal shapes stay legal, including two that look like operators and
    // are not.
    const ok = [_][]const bson.Pair{
        &.{.{ .key = "a", .value = .{ .doc = &.{.{ .key = "$gt", .value = .{ .int32 = 1 } }} } }},
        // An empty document is a value to compare against.
        &.{.{ .key = "a", .value = .{ .doc = &.{} } }},
        // A field name first makes the whole thing data.
        &.{.{ .key = "a", .value = .{ .doc = &.{
            .{ .key = "b", .value = .{ .int32 = 2 } },
            .{ .key = "$gt", .value = .{ .int32 = 1 } },
        } } }},
        // Carries no predicate; mongod ignores it.
        &.{.{ .key = "$comment", .value = .{ .string = "why" } }},
        &.{.{ .key = "$and", .value = .{ .array = &.{
            .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} },
        } } }},
    };
    for (ok) |f| {
        var diag: FilterDiagnostic = .{};
        try validate_filter(f, &diag);
    }
}

test "a $pull condition is judged with both grammars" {
    // Measured on mongod 8.3.7: `{$gt: 5}` is a field-level operator applied to
    // the element, `{$or: [...]}` is a top-level one applied to it as a
    // document, and `{b: 1}` is a filter over its fields. An unknown name gets
    // the top-level message even where a field-level operator is accepted.
    const gt: bson.Value = .{ .doc = &.{.{ .key = "$gt", .value = .{ .int32 = 5 } }} };
    const or_: bson.Value = .{ .doc = &.{.{ .key = "$or", .value = .{ .array = &.{
        .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 1 } }} },
    } } }} };
    const fields: bson.Value = .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 1 } }} };
    for ([_]bson.Value{ gt, or_, fields, .{ .int32 = 5 } }) |c| {
        var diag: FilterDiagnostic = .{};
        try validate_pull_condition(c, &diag);
    }
    var diag: FilterDiagnostic = .{};
    const bogus: bson.Value = .{ .doc = &.{.{ .key = "$bogus", .value = .{ .int32 = 1 } }} };
    try testing.expectError(error.BadFilter, validate_pull_condition(bogus, &diag));
    try testing.expectEqual(FilterDiagnostic.Kind.unknown_top_level, diag.kind);
}

test "basic filters" {
    const d = doc_of(&.{
        .{ .key = "_id", .value = .{ .int32 = 1 } },
        .{ .key = "age", .value = .{ .int32 = 30 } },
        .{ .key = "name", .value = .{ .string = "alice" } },
        .{ .key = "tags", .value = .{ .array = &.{ .{ .string = "a" }, .{ .string = "b" } } } },
    });
    try testing.expect(try matches(testing.allocator, &doc_of(&.{}), &d));
    try testing.expect(try matches(testing.allocator, &doc_of(&.{.{ .key = "age", .value = .{ .int32 = 30 } }}), &d));
    try testing.expect(!try matches(testing.allocator, &doc_of(&.{.{ .key = "age", .value = .{ .int32 = 31 } }}), &d));
    try testing.expect(try matches(testing.allocator, &doc_of(&.{.{ .key = "age", .value = .{ .doc = &.{.{ .key = "$gt", .value = .{ .int32 = 20 } }} } }}), &d));
    try testing.expect(!try matches(testing.allocator, &doc_of(&.{.{ .key = "age", .value = .{ .doc = &.{.{ .key = "$gt", .value = .{ .int32 = 30 } }} } }}), &d));
    try testing.expect(try matches(testing.allocator, &doc_of(&.{.{ .key = "age", .value = .{ .doc = &.{.{ .key = "$in", .value = .{ .array = &.{ .{ .int32 = 29 }, .{ .int32 = 30 } } } }} } }}), &d));
    try testing.expect(try matches(testing.allocator, &doc_of(&.{.{ .key = "missing", .value = .{ .doc = &.{.{ .key = "$exists", .value = .{ .bool = false } }} } }}), &d));
    try testing.expect(try matches(testing.allocator, &doc_of(&.{.{ .key = "tags", .value = .{ .string = "b" } }}), &d));
    try testing.expect(try matches(testing.allocator, &doc_of(&.{.{ .key = "tags", .value = .{ .doc = &.{.{ .key = "$size", .value = .{ .int32 = 2 } }} } }}), &d));
}

test "regex filter" {
    const d = doc_of(&.{.{ .key = "name", .value = .{ .string = "Alice Smith" } }});
    try testing.expect(try matches(testing.allocator, &doc_of(&.{.{ .key = "name", .value = .{ .doc = &.{
        .{ .key = "$regex", .value = .{ .string = "^al" } },
        .{ .key = "$options", .value = .{ .string = "i" } },
    } } }}), &d));
    try testing.expect(!try matches(testing.allocator, &doc_of(&.{.{ .key = "name", .value = .{ .doc = &.{.{ .key = "$regex", .value = .{ .string = "^X" } }} } }}), &d));
    try testing.expect(!try matches(testing.allocator, &doc_of(&.{.{ .key = "name", .value = .{ .doc = &.{.{ .key = "$regex", .value = .{ .string = "sm[i]th$" } }} } }}), &d));
    try testing.expect(try matches(testing.allocator, &doc_of(&.{.{ .key = "name", .value = .{ .doc = &.{.{ .key = "$regex", .value = .{ .string = "th$" } }} } }}), &d));
    // The same operator with a BSON regular expression operand, which a driver
    // sends for `{$regex: /^al/}`. This used to match nothing.
    try testing.expect(try matches(testing.allocator, &doc_of(&.{.{ .key = "name", .value = .{ .doc = &.{.{ .key = "$regex", .value = .{ .regex = .{ .pattern = "^Al", .options = "" } } }} } }}), &d));
    try testing.expect(try matches(testing.allocator, &doc_of(&.{.{ .key = "name", .value = .{ .doc = &.{.{ .key = "$regex", .value = .{ .regex = .{ .pattern = "^AL", .options = "i" } } }} } }}), &d));
    try testing.expect(!try matches(testing.allocator, &doc_of(&.{.{ .key = "name", .value = .{ .doc = &.{.{ .key = "$regex", .value = .{ .regex = .{ .pattern = "^AL", .options = "" } } }} } }}), &d));
}

test "regex engine basics" {
    try testing.expect(try regex_match(testing.allocator, "abc", "", "xabcx"));
    try testing.expect(try regex_match(testing.allocator, "^abc", "", "abc"));
    try testing.expect(!try regex_match(testing.allocator, "^abc", "", "xabc"));
    try testing.expect(try regex_match(testing.allocator, "a.c", "", "abc"));
    try testing.expect(try regex_match(testing.allocator, "a*b", "", "aaab"));
    try testing.expect(try regex_match(testing.allocator, "a+b", "", "aab"));
    try testing.expect(try regex_match(testing.allocator, "colou?r", "", "color"));
    try testing.expect(try regex_match(testing.allocator, "colou?r", "", "colour"));
    try testing.expect(try regex_match(testing.allocator, "[0-9]+", "", "abc123def"));
    try testing.expect(!try regex_match(testing.allocator, "^[0-9]+$", "", "abc123"));
    try testing.expect(try regex_match(testing.allocator, "(ab|cd)e", "", "cde"));
    try testing.expect(try regex_match(testing.allocator, "a\\.b", "", "a.b"));
    try testing.expect(try regex_match(testing.allocator, "^foo$", "", "foo"));
    try testing.expect(!try regex_match(testing.allocator, "^foo$", "", "foobar"));
    try testing.expect(try regex_match(testing.allocator, "hello", "i", "HELLO"));
    try testing.expect(try regex_match(testing.allocator, "^a+$", "", "aaaa"));
    try testing.expect(!try regex_match(testing.allocator, "^a+$", "", "aaab"));
}

test "regex hostile input does not crash" {
    // Escaped paren inside a group used to underflow the alternation scan.
    // Pattern is: "(" ++ "\" ++ "))", a group containing an escaped ')'.
    const hostile = "(" ++ "\\" ++ "))";
    try testing.expect(try regex_match(testing.allocator, hostile, "", ")"));
    try testing.expect(!try regex_match(testing.allocator, hostile, "", "x"));
    try testing.expect(try regex_match(testing.allocator, "a" ++ "\\" ++ "|b", "", "a|b"));
    // Deeply nested groups must be rejected, not overflow the stack.
    const deep = @as([300]u8, @splat('(')) ++ "x" ++ @as([300]u8, @splat(')'));
    try testing.expect(!try regex_match(testing.allocator, deep, "", "x"));
}

test "regex: the syntax that used to be read as literal bytes" {
    const gpa = testing.allocator;
    try testing.expect(try regex_match(gpa, "\\d+", "", "abc123"));
    try testing.expect(!try regex_match(gpa, "\\d", "", "ddd"));
    try testing.expect(try regex_match(gpa, "cat|dog", "", "hotdog"));
    try testing.expect(!try regex_match(gpa, "^cat|dog$", "", "xcatx"));
    try testing.expect(try regex_match(gpa, "^(ab)+$", "", "abab"));
    try testing.expect(!try regex_match(gpa, "^(ab)+$", "", "aba"));
    try testing.expect(try regex_match(gpa, "(a|ab)c", "", "abc"));
    try testing.expect(try regex_match(gpa, "^\\w+@\\w+\\.com$", "", "me@ex.com"));
    try testing.expect(try regex_match(gpa, "[\\d_]+$", "", "a_9"));
    try testing.expect(try regex_match(gpa, "[^a-c]", "i", "aBd"));
    try testing.expect(!try regex_match(gpa, "^[^a-c]+$", "i", "aBC"));
    try testing.expect(try regex_match(gpa, "^foo$", "", "foo\n"));
    try testing.expect(try regex_match(gpa, "^b$", "m", "a\nb\nc"));
    try testing.expect(!try regex_match(gpa, "^b$", "", "a\nb\nc"));
    try testing.expect(try regex_match(gpa, "a.c", "s", "a\nc"));
    try testing.expect(!try regex_match(gpa, "a.c", "", "a\nc"));
    try testing.expect(try regex_match(gpa, "", "", ""));
    try testing.expect(try regex_match(gpa, "a*?b", "", "aab"));
}

test "regex: what the engine does not implement is refused, not guessed" {
    const refused = [_][]const u8{
        "a{2}", "\\bword", "(?i)a", "(a)\\1", "[[:alpha:]]", "a*+", "*a", "a)", "(a", "[a",
    };
    for (refused) |p| {
        try testing.expect(regex_refusal(p, "") != null);
    }
    try testing.expect(regex_refusal("a", "x") != null);
    try testing.expect(regex_refusal("^(cat|dog)s?\\d*$", "imsu") == null);
    const long: [regex_max_len + 1]u8 = @splat('a');
    try testing.expect(regex_refusal(&long, "") != null);
}

test "regex: no input costs exponential time or a deep stack" {
    const gpa = testing.allocator;
    // Took seconds with backtracking; each extra `a?` doubled it.
    var nasty: [1 + 80 + 40 + 1]u8 = undefined;
    nasty[0] = '^';
    for (0..40) |i| nasty[1 + 2 * i ..][0..2].* = "a?".*;
    @memset(nasty[81..121], 'a');
    nasty[121] = '$';
    var text: [40]u8 = @splat('a');
    try testing.expect(try regex_match(gpa, &nasty, "", &text));
    text[39] = 'b';
    try testing.expect(!try regex_match(gpa, &nasty, "", &text));
    // 100,000 `a*` overflowed the stack and crashed the server.
    const many = try gpa.alloc(u8, 16000 * 2);
    defer gpa.free(many);
    for (0..16000) |i| many[2 * i ..][0..2].* = "a*".*;
    try testing.expect(try regex_match(gpa, many, "", "aaaa"));
    // The cost is program x text; past the budget the query is refused.
    const literal: [regex_max_len]u8 = @splat('a');
    try testing.expectError(error.RegexTooComplex, regex_match(gpa, &literal, "", &literal));
    try testing.expect(try regex_match(gpa, literal[0..100], "", &literal));
}

test "long array values are not truncated" {
    var items: [30]bson.Value = undefined;
    for (0..30) |i| items[i] = .{ .int32 = @intCast(i) };
    const d = doc_of(&.{.{ .key = "tags", .value = .{ .array = &items } }});
    try testing.expect(try matches(testing.allocator, &doc_of(&.{.{ .key = "tags", .value = .{ .int32 = 29 } }}), &d));
    try testing.expect(!try matches(testing.allocator, &doc_of(&.{.{ .key = "tags", .value = .{ .int32 = 30 } }}), &d));
}

test "multikey path with several array candidates does not use-after-free" {
    // Two array candidates at the path. Flattening the first appends past the
    // initial capacity, which used to reallocate the buffer while a captured
    // slice was still being iterated.
    var big: [20]bson.Value = undefined;
    for (0..20) |j| big[j] = .{ .int32 = @intCast(j) };
    const d = doc_of(&.{.{ .key = "items", .value = .{ .array = &.{
        .{ .doc = &.{.{ .key = "tags", .value = .{ .array = &big } }} },
        .{ .doc = &.{.{ .key = "tags", .value = .{ .array = &.{.{ .string = "needle" }} } }} },
    } } }});
    try testing.expect(try matches(testing.allocator, &doc_of(&.{.{ .key = "items.tags", .value = .{ .string = "needle" } }}), &d));
    // The whole flattened array is searched, not just the first element.
    try testing.expect(try matches(testing.allocator, &doc_of(&.{.{ .key = "items.tags", .value = .{ .int32 = 19 } }}), &d));
}

test "OOM during value collection propagates, not a false match" {
    // A failed candidate collection must return an error, not an empty
    // candidate list. An empty list would make negating operators like $ne
    // and $exists:false report a match: a wrong answer instead of an error.
    //
    // Collection only reaches the allocator once a path yields more than
    // `inline_candidates` values, so use an array long enough to spill.
    var many: [32]bson.Value = undefined;
    for (&many, 0..) |*v, i| v.* = .{ .int32 = @intCast(i) };
    const d = doc_of(&.{.{ .key = "x", .value = .{ .array = &many } }});

    const ne = doc_of(&.{.{ .key = "x", .value = .{ .doc = &.{.{ .key = "$ne", .value = .{ .int32 = 999 } }} } }});
    var buf: [16]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    try testing.expectError(error.OutOfMemory, matches(fba.allocator(), &ne, &d));

    const ex = doc_of(&.{.{ .key = "x", .value = .{ .doc = &.{.{ .key = "$exists", .value = .{ .bool = false } }} } }});
    try testing.expectError(error.OutOfMemory, matches(fba.allocator(), &ex, &d));
}

test "the common single-value match needs no allocator at all" {
    // The counterpart of the test above: a field yielding a few values is
    // collected on the stack, so a scan does not allocate per filter field per
    // document. A failing allocator must still give the correct answer, not
    // an error.
    const d = doc_of(&.{
        .{ .key = "x", .value = .{ .int32 = 5 } },
        .{ .key = "s", .value = .{ .string = "hi" } },
    });

    var buf: [0]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const failing = fba.allocator();

    const eq = doc_of(&.{.{ .key = "x", .value = .{ .int32 = 5 } }});
    try testing.expect(try matches(failing, &eq, &d));

    const ne = doc_of(&.{.{ .key = "x", .value = .{ .doc = &.{.{ .key = "$ne", .value = .{ .int32 = 5 } }} } }});
    try testing.expect(!try matches(failing, &ne, &d));

    const missing = doc_of(&.{.{ .key = "zz", .value = .{ .doc = &.{.{ .key = "$exists", .value = .{ .bool = false } }} } }});
    try testing.expect(try matches(failing, &missing, &d));

    const range = doc_of(&.{.{ .key = "x", .value = .{ .doc = &.{
        .{ .key = "$gte", .value = .{ .int32 = 1 } },
        .{ .key = "$lt", .value = .{ .int32 = 10 } },
    } } }});
    try testing.expect(try matches(failing, &range, &d));
}

test "documents compare by field name too" {
    try testing.expectEqual(std.math.Order.lt, bson.compare(
        .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} },
        .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 1 } }} },
    ));
}

test "dot path filters" {
    const d = doc_of(&.{
        .{ .key = "user", .value = .{ .doc = &.{
            .{ .key = "profile", .value = .{ .doc = &.{.{ .key = "age", .value = .{ .int32 = 25 } }} } },
        } } },
        .{ .key = "items", .value = .{ .array = &.{
            .{ .doc = &.{.{ .key = "sku", .value = .{ .string = "x" } }} },
            .{ .doc = &.{.{ .key = "sku", .value = .{ .string = "y" } }} },
        } } },
    });
    try testing.expect(try matches(testing.allocator, &doc_of(&.{.{ .key = "user.profile.age", .value = .{ .int32 = 25 } }}), &d));
    try testing.expect(!try matches(testing.allocator, &doc_of(&.{.{ .key = "user.profile.age", .value = .{ .int32 = 26 } }}), &d));
    try testing.expect(try matches(testing.allocator, &doc_of(&.{.{ .key = "items.sku", .value = .{ .string = "y" } }}), &d));
}

test "array index dot path and bare regex value" {
    const d = doc_of(&.{
        .{ .key = "tags", .value = .{ .array = &.{
            .{ .string = "c" },
            .{ .string = "a" },
        } } },
        .{ .key = "name", .value = .{ .string = "carol" } },
    });
    // tags.0 addresses the first element.
    try testing.expect(try matches(testing.allocator, &doc_of(&.{.{ .key = "tags.0", .value = .{ .string = "c" } }}), &d));
    try testing.expect(!try matches(testing.allocator, &doc_of(&.{.{ .key = "tags.1", .value = .{ .string = "c" } }}), &d));
    try testing.expect(!try matches(testing.allocator, &doc_of(&.{.{ .key = "tags.5", .value = .{ .string = "c" } }}), &d));
    // Bare BSON regex value behaves like {$regex: "re"}.
    try testing.expect(try matches(testing.allocator, &doc_of(&.{.{ .key = "name", .value = .{ .regex = .{ .pattern = "^c", .options = "" } } }}), &d));
    try testing.expect(!try matches(testing.allocator, &doc_of(&.{.{ .key = "name", .value = .{ .regex = .{ .pattern = "^z", .options = "" } } }}), &d));
}

test "a path that distributes over an array with nothing to descend into is not a missing field" {
    const gpa = testing.allocator;
    // The rule behind `path_absent`, measured against mongod and recorded in
    // PLAN §6: `{"a.b": null}` matches a document whose path is missing, not
    // one whose path distributed onto nothing. Both yield no values, so
    // "nothing collected" cannot be the test.
    const Case = struct { what: []const u8, doc: []const bson.Pair, want: bool };
    const cases = [_]Case{
        // Missing: nothing on the path, or a path that descends into a scalar.
        .{ .what = "{}", .want = true, .doc = &.{.{ .key = "z", .value = .{ .int32 = 1 } }} },
        .{ .what = "{a: 7}", .want = true, .doc = &.{.{ .key = "a", .value = .{ .int32 = 7 } }} },
        // An array element that is a document and lacks `b` is missing `b`.
        .{ .what = "{a: [{}]}", .want = true, .doc = &.{
            .{ .key = "a", .value = .{ .array = &.{.{ .doc = &.{} }} } },
        } },
        // Distributed onto nothing: no document that could be missing `b`.
        .{ .what = "{a: []}", .want = false, .doc = &.{
            .{ .key = "a", .value = .{ .array = &.{} } },
        } },
        .{ .what = "{a: [1, 2]}", .want = false, .doc = &.{
            .{ .key = "a", .value = .{ .array = &.{ .{ .int32 = 1 }, .{ .int32 = 2 } } } },
        } },
        // One element has `b` and another is missing it. Measured against
        // mongod 8.3.7: this matches. A rule that substitutes only when nothing
        // was collected gets this wrong, because the first element already
        // produced a candidate.
        .{ .what = "{a: [{b: 1}, {}]}", .want = true, .doc = &.{
            .{ .key = "a", .value = .{ .array = &.{
                .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 1 } }} },
                .{ .doc = &.{} },
            } } },
        } },
        // With no element missing `b`, there is no null to add.
        .{ .what = "{a: [{b: 1}, {b: 2}]}", .want = false, .doc = &.{
            .{ .key = "a", .value = .{ .array = &.{
                .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 1 } }} },
                .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 2 } }} },
            } } },
        } },
        // Present, so nothing is substituted either way.
        .{ .what = "{a: {b: null}}", .want = true, .doc = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "b", .value = .null }} } },
        } },
        .{ .what = "{a: {b: 1}}", .want = false, .doc = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 1 } }} } },
        } },
    };

    const filter: []const bson.Pair = &.{.{ .key = "a.b", .value = .null }};
    // Both matchers, for the reason given in the test below: a rule in one and
    // not the other makes a filter answer differently after a checkpoint.
    for (cases) |c| {
        errdefer std.debug.print("case: {s}\n", .{c.what});
        const d = doc_of(c.doc);
        var bytes: std.ArrayListUnmanaged(u8) = .empty;
        defer bytes.deinit(gpa);
        try bson.write_doc(d.pairs, gpa, &bytes);
        try testing.expectEqual(c.want, try matches(gpa, &doc_of(filter), &d));
        try testing.expectEqual(c.want, try matches_bytes(gpa, filter, bytes.items));
    }

    // `$exists` is not in the equality family and must not change: an empty
    // array still has no `a.b`, which is separate from whether it counts as
    // null.
    const exists_false: []const bson.Pair = &.{
        .{ .key = "a.b", .value = .{ .doc = &.{.{ .key = "$exists", .value = .{ .bool = false } }} } },
    };
    const empty = doc_of(&.{.{ .key = "a", .value = .{ .array = &.{} } }});
    var eb: std.ArrayListUnmanaged(u8) = .empty;
    defer eb.deinit(gpa);
    try bson.write_doc(empty.pairs, gpa, &eb);
    try testing.expect(try matches(gpa, &doc_of(exists_false), &empty));
    try testing.expect(try matches_bytes(gpa, exists_false, eb.items));

    // An index past the end of an array is missing, like a missing field: the
    // numeric segment addresses one element instead of distributing.
    const past: []const bson.Pair = &.{.{ .key = "a.5", .value = .null }};
    const two = doc_of(&.{
        .{ .key = "a", .value = .{ .array = &.{ .{ .int32 = 1 }, .{ .int32 = 2 } } } },
    });
    var tb: std.ArrayListUnmanaged(u8) = .empty;
    defer tb.deinit(gpa);
    try bson.write_doc(two.pairs, gpa, &tb);
    try testing.expect(try matches(gpa, &doc_of(past), &two));
    try testing.expect(try matches_bytes(gpa, past, tb.items));
}

test "a missing field is null to equality and to the inequalities that include it" {
    const gpa = testing.allocator;
    // No `a` at all. The index layer stores this document under null in a
    // non-sparse index. The matcher used to disagree, so `find({a: null})`
    // returned nothing here and two documents on mongod.
    const d = doc_of(&.{ .{ .key = "_id", .value = .{ .int32 = 1 } }, .{ .key = "z", .value = .{ .int32 = 1 } } });

    // A table of static filters: `&.{...}` inside a `const` initializer is a
    // comptime constant, while the same value returned from a helper would
    // point into that helper's dead frame.
    const Case = struct { what: []const u8, filter: []const bson.Pair, want: bool };
    const cases = [_]Case{
        // The equality family sees a null...
        .{ .what = "{a: null}", .want = true, .filter = &.{
            .{ .key = "a", .value = .null },
        } },
        .{ .what = "$eq null", .want = true, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$eq", .value = .null }} } },
        } },
        .{ .what = "$in [null, 1]", .want = true, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$in", .value = .{ .array = &.{
                .null,
                .{ .int32 = 1 },
            } } }} } },
        } },
        // ...including through a dotted path that stops short...
        .{ .what = "{a.b: null}", .want = true, .filter = &.{
            .{ .key = "a.b", .value = .null },
        } },
        // ...and the negations exclude it, which a plain "true when there are
        // no candidates" rule would get backwards.
        .{ .what = "$ne null", .want = false, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$ne", .value = .null }} } },
        } },
        .{ .what = "$nin [null]", .want = false, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$nin", .value = .{ .array = &.{.null} } }} } },
        } },
        // A non-null equality still finds nothing.
        .{ .what = "{a: 1}", .want = false, .filter = &.{
            .{ .key = "a", .value = .{ .int32 = 1 } },
        } },
        .{ .what = "$ne 1", .want = true, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$ne", .value = .{ .int32 = 1 } }} } },
        } },
        // The comparison operators see it too; this test originally had it
        // backwards. Measured on mongod 8.3.7, `{a: {$gte: null}}` and
        // `{a: {$lte: null}}` both match a document with no `a`. The strict
        // two do not, because null is neither below nor above itself.
        .{ .what = "$gte null", .want = true, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$gte", .value = .null }} } },
        } },
        .{ .what = "$lte null", .want = true, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$lte", .value = .null }} } },
        } },
        .{ .what = "$gt null", .want = false, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$gt", .value = .null }} } },
        } },
        .{ .what = "$lt null", .want = false, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$lt", .value = .null }} } },
        } },
        // `{$gte: MinKey()}` ("a field of any type") showed the narrower rule
        // was wrong: it skipped the documents that had no field.
        .{ .what = "$gte MinKey", .want = true, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$gte", .value = .min_key }} } },
        } },
        // A bracketed comparison against a value still finds nothing: null is
        // not in the number bracket. Mutation check: remove the bracket test in
        // `match_operator` and this fails.
        .{ .what = "$lt 5", .want = false, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$lt", .value = .{ .int32 = 5 } }} } },
        } },
        .{ .what = "$type null", .want = false, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$type", .value = .{ .string = "null" } }} } },
        } },
        .{ .what = "$size 0", .want = false, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$size", .value = .{ .int32 = 0 } }} } },
        } },
        .{ .what = "$exists false", .want = true, .filter = &.{
            .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$exists", .value = .{ .bool = false } }} } },
        } },
    };

    // The byte matcher serves scans and the tree matcher everything else, so
    // both run over every case: a rule in one and not the other would make a
    // filter answer differently after a checkpoint.
    var bytes: std.ArrayListUnmanaged(u8) = .empty;
    defer bytes.deinit(gpa);
    try bson.write_doc(d.pairs, gpa, &bytes);
    for (cases) |c| {
        errdefer std.debug.print("case: {s}\n", .{c.what});
        try testing.expectEqual(c.want, try matches(gpa, &doc_of(c.filter), &d));
        try testing.expectEqual(c.want, try matches_bytes(gpa, c.filter, bytes.items));
    }

    // An explicit null is unaffected, and so is a value.
    const eq_null: []const bson.Pair = &.{.{ .key = "a", .value = .null }};
    const ne_null: []const bson.Pair = &.{
        .{ .key = "a", .value = .{ .doc = &.{.{ .key = "$ne", .value = .null }} } },
    };
    const explicit = doc_of(&.{.{ .key = "a", .value = .null }});
    try testing.expect(try matches(gpa, &doc_of(eq_null), &explicit));
    try testing.expect(!try matches(gpa, &doc_of(ne_null), &explicit));
    const valued = doc_of(&.{.{ .key = "a", .value = .{ .int32 = 1 } }});
    try testing.expect(!try matches(gpa, &doc_of(eq_null), &valued));
    try testing.expect(try matches(gpa, &doc_of(ne_null), &valued));
}

test "sort compares by BSON order" {
    const a = doc_of(&.{ .{ .key = "n", .value = .{ .int32 = 2 } }, .{ .key = "x", .value = .{ .string = "a" } } });
    const b = doc_of(&.{ .{ .key = "n", .value = .{ .int32 = 10 } }, .{ .key = "x", .value = .{ .string = "b" } } });
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();

    var docs = [_]*const bson.Document{ &b, &a };
    const asc = [_]SortKey{.{ .path = "n", .descending = false }};
    try sort_docs(arena.allocator(), &docs, &asc);
    try testing.expect(docs[0] == &a);
    try testing.expect(docs[1] == &b);

    var docs2 = [_]*const bson.Document{ &a, &b };
    const desc = [_]SortKey{.{ .path = "n", .descending = true }};
    try sort_docs(arena.allocator(), &docs2, &desc);
    try testing.expect(docs2[0] == &b);

    const missing = [_]SortKey{.{ .path = "zz", .descending = false }};
    try sort_docs(arena.allocator(), &docs2, &missing);
    try testing.expect(docs2[0] == &b); // stable-ish: order untouched by missing key
}

test "first_value_at agrees with collect_values on its first element" {
    // The sort decorate pass is correct only if this equivalence holds, so
    // exercise the traversal shapes that differ: dotted paths, arrays of
    // documents (multikey), numeric element addressing, repeated keys, and
    // the depth cutoff.
    const gpa = testing.allocator;

    const inner = [_]bson.Pair{
        .{ .key = "x", .value = .{ .int32 = 7 } },
        .{ .key = "y", .value = .{ .string = "deep" } },
    };
    const arr_docs = [_]bson.Value{
        .{ .doc = &[_]bson.Pair{.{ .key = "v", .value = .{ .int32 = 1 } }} },
        .{ .doc = &[_]bson.Pair{.{ .key = "v", .value = .{ .int32 = 2 } }} },
    };
    const plain_arr = [_]bson.Value{ .{ .int32 = 10 }, .{ .int32 = 20 } };

    const d = doc_of(&.{
        .{ .key = "n", .value = .{ .int32 = 5 } },
        .{ .key = "sub", .value = .{ .doc = &inner } },
        .{ .key = "items", .value = .{ .array = &arr_docs } },
        .{ .key = "nums", .value = .{ .array = &plain_arr } },
        // A repeated key: collect_values appends both, sorting takes the first.
        .{ .key = "dup", .value = .{ .int32 = 100 } },
        .{ .key = "dup", .value = .{ .int32 = 200 } },
    });

    const paths = [_][]const u8{
        "n",       "sub",      "sub.x",   "sub.y",     "sub.missing",
        "items",   "items.v",  "items.0", "items.1.v", "items.9",
        "nums",    "nums.0",   "nums.1",  "nums.5",    "dup",
        "missing", "n.deeper", "",        "sub.x.y",
    };

    for (paths) |path| {
        var list: std.ArrayListUnmanaged(bson.Value) = .empty;
        defer list.deinit(gpa);
        try collect_values(gpa, d.pairs, path, &list, 0);

        const first = first_value_at(d.pairs, path, 0);
        if (list.items.len == 0) {
            testing.expect(first == null) catch |e| {
                std.debug.print("path '{s}': collect empty but first_value_at returned a value\n", .{
                    path,
                });
                return e;
            };
        } else {
            testing.expect(first != null) catch |e| {
                std.debug.print("path '{s}': collect got {d} values but first_value_at returned null\n", .{
                    path,
                    list.items.len,
                });
                return e;
            };
            testing.expectEqual(std.math.Order.eq, bson.compare(list.items[0], first.?)) catch |e| {
                std.debug.print("path '{s}': first value mismatch\n", .{path});
                return e;
            };
        }
    }
}

test "top-k selection matches a full sort on the leading page" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();

    // Values with many ties, so the heap's boundary behaviour is exercised.
    var prng = std.Random.DefaultPrng.init(0xA11CE);
    const rand = prng.random();
    const n = 300;

    var storage: [n]bson.Document = undefined;
    var pairs: [n][2]bson.Pair = undefined;
    for (0..n) |i| {
        pairs[i] = .{
            .{ .key = "a", .value = .{ .int32 = rand.intRangeAtMost(i32, 0, 9) } },
            .{ .key = "b", .value = .{ .int32 = @intCast(i) } },
        };
        storage[i] = doc_of(pairs[i][0..]);
    }

    const key_sets = [_][]const SortKey{
        &.{.{ .path = "a", .descending = false }},
        &.{.{ .path = "a", .descending = true }},
        // Second key breaks every tie, so the page is fully determined.
        &.{ .{ .path = "a", .descending = false }, .{ .path = "b", .descending = false } },
        &.{ .{ .path = "a", .descending = true }, .{ .path = "b", .descending = false } },
    };

    for (key_sets) |keys| {
        for ([_]usize{ 1, 2, 20, 299, 300, 301 }) |k| {
            var full: [n]*const bson.Document = undefined;
            var topk: [n]*const bson.Document = undefined;
            for (0..n) |i| {
                full[i] = &storage[i];
                topk[i] = &storage[i];
            }

            try sort_docs(arena.allocator(), &full, keys);
            try sort_docs_top_k(arena.allocator(), &topk, keys, k);

            const page = @min(k, n);
            for (0..page) |i| {
                // Ties make document identity ambiguous, so compare the sort
                // keys instead of the pointers.
                for (keys) |sk| {
                    const want = first_value_at(full[i].pairs, sk.path, 0) orelse bson.Value.null;
                    const got = first_value_at(topk[i].pairs, sk.path, 0) orelse bson.Value.null;
                    testing.expectEqual(std.math.Order.eq, bson.compare(want, got)) catch |e| {
                        std.debug.print("k={d} pos={d} key='{s}' diverged from the full sort\n", .{
                            k,
                            i,
                            sk.path,
                        });
                        return e;
                    };
                }
            }
        }
    }
}

test "projection inclusion and exclusion" {
    const d = doc_of(&.{
        .{ .key = "_id", .value = .{ .int32 = 1 } },
        .{ .key = "a", .value = .{ .int32 = 1 } },
        .{ .key = "b", .value = .{ .int32 = 2 } },
        .{ .key = "nested", .value = .{ .doc = &.{
            .{ .key = "x", .value = .{ .int32 = 3 } },
            .{ .key = "y", .value = .{ .int32 = 4 } },
        } } },
    });

    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();

    var out: std.ArrayListUnmanaged(bson.Pair) = .empty;
    defer out.deinit(arena.allocator());
    try project(arena.allocator(), &d, &doc_of(&.{
        .{ .key = "a", .value = .{ .int32 = 1 } },
        .{ .key = "nested.x", .value = .{ .int32 = 1 } },
    }), &out);
    try testing.expectEqual(@as(usize, 3), out.items.len);
    try testing.expect(bson.get_pair(out.items, "a") != null);
    try testing.expect(bson.get_pair(out.items, "b") == null);
    const nx = bson.get_pair(out.items, "nested").?;
    try testing.expectEqual(@as(usize, 1), nx.doc.len);
    try testing.expectEqualStrings("x", nx.doc[0].key);

    // {_id: 0} alone: everything except _id.
    out.clearRetainingCapacity();
    try project(arena.allocator(), &d, &doc_of(&.{.{ .key = "_id", .value = .{ .int32 = 0 } }}), &out);
    try testing.expect(bson.get_pair(out.items, "_id") == null);
    try testing.expect(bson.get_pair(out.items, "a") != null);
    try testing.expect(bson.get_pair(out.items, "b") != null);

    // Mixed inclusion with _id: 0: only listed fields, no _id.
    out.clearRetainingCapacity();
    try project(arena.allocator(), &d, &doc_of(&.{
        .{ .key = "_id", .value = .{ .int32 = 0 } },
        .{ .key = "a", .value = .{ .int32 = 1 } },
    }), &out);
    try testing.expect(bson.get_pair(out.items, "_id") == null);
    try testing.expect(bson.get_pair(out.items, "a") != null);
    try testing.expect(bson.get_pair(out.items, "b") == null);

    out.clearRetainingCapacity();
    try project(arena.allocator(), &d, &doc_of(&.{
        .{ .key = "b", .value = .{ .int32 = 0 } },
        .{ .key = "nested.x", .value = .{ .int32 = 0 } },
    }), &out);
    try testing.expect(bson.get_pair(out.items, "a") != null);
    try testing.expect(bson.get_pair(out.items, "b") == null);
    const n = bson.get_pair(out.items, "nested").?;
    try testing.expectEqual(@as(usize, 1), n.doc.len);
    try testing.expectEqualStrings("y", n.doc[0].key);
}

test "and/or filters" {
    const d = doc_of(&.{ .{ .key = "a", .value = .{ .int32 = 1 } }, .{ .key = "b", .value = .{ .int32 = 2 } } });
    try testing.expect(try matches(testing.allocator, &doc_of(&.{.{ .key = "$and", .value = .{ .array = &.{
        .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 1 } }} },
        .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 2 } }} },
    } } }}), &d));
    try testing.expect(try matches(testing.allocator, &doc_of(&.{.{ .key = "$or", .value = .{ .array = &.{
        .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 99 } }} },
        .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 2 } }} },
    } } }}), &d));
    try testing.expect(!try matches(testing.allocator, &doc_of(&.{.{ .key = "$or", .value = .{ .array = &.{
        .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = 99 } }} },
        .{ .doc = &.{.{ .key = "b", .value = .{ .int32 = 99 } }} },
    } } }}), &d));
}

test "byte matcher agrees with the tree matcher on a corpus" {
    // The scan path matches stored documents as canonical BSON bytes,
    // skipping fields by length; the tree path walks materialized pairs.
    // They must agree exactly, so the byte matcher is checked against the tree
    // matcher over a corpus of scalars, operators, dot paths, multikey arrays,
    // nested docs, $and/$or and missing fields.
    const gpa = testing.allocator;
    var prng = std.Random.DefaultPrng.init(0xB17E_7E);
    const rand = prng.random();

    const n = 200;
    var bytes_list: std.ArrayListUnmanaged([]u8) = .empty;
    defer {
        for (bytes_list.items) |b| gpa.free(b);
        bytes_list.deinit(gpa);
    }
    for (0..n) |_| {
        const a = rand.intRangeAtMost(i32, 0, 10);
        var pairs: [4]bson.Pair = undefined;
        var np: usize = 0;
        pairs[np] = .{ .key = "a", .value = .{ .int32 = a } };
        np += 1;
        pairs[np] = .{ .key = "b", .value = .{ .string = if (rand.boolean()) "x" else "y" } };
        np += 1;
        if (rand.boolean()) {
            pairs[np] = .{ .key = "tags", .value = .{ .array = &.{ .{ .string = "m" }, .{ .string = "n" } } } };
            np += 1;
        }
        if (rand.boolean()) {
            pairs[np] = .{ .key = "d", .value = .{ .doc = &.{.{ .key = "e", .value = .{ .int32 = a } }} } };
            np += 1;
        }
        var out: std.ArrayListUnmanaged(u8) = .empty;
        defer out.deinit(gpa);
        try bson.write_doc(pairs[0..np], gpa, &out);
        try bytes_list.append(gpa, try gpa.dupe(u8, out.items));
    }

    for (0..500) |case| {
        const a = rand.intRangeAtMost(i32, 0, 12);
        const s = if (rand.boolean()) "x" else "m";
        // Values are copied into a per-iteration arena so nested literals
        // cannot dangle.
        var farena = std.heap.ArenaAllocator.init(gpa);
        defer farena.deinit();
        const fa = farena.allocator();
        var f_pairs: std.ArrayListUnmanaged(bson.Pair) = .empty;
        defer f_pairs.deinit(fa);
        switch (rand.intRangeAtMost(u8, 0, 9)) {
            0 => try f_pairs.append(fa, .{ .key = "a", .value = .{ .int32 = a } }),
            1 => {
                const v = try bson.copy_value(fa, .{ .doc = &.{.{ .key = "$gt", .value = .{ .int32 = a } }} });
                try f_pairs.append(fa, .{ .key = "a", .value = v });
            },
            2 => try f_pairs.append(fa, .{ .key = "b", .value = .{ .string = s } }),
            3 => try f_pairs.append(fa, .{ .key = "tags", .value = .{ .string = s } }),
            4 => try f_pairs.append(fa, .{ .key = "d.e", .value = .{ .int32 = a } }),
            5 => {
                const v = try bson.copy_value(fa, .{ .doc = &.{.{ .key = "$in", .value = .{ .array = &.{ .{ .int32 = a }, .{ .int32 = a + 1 } } } }} });
                try f_pairs.append(fa, .{ .key = "a", .value = v });
            },
            6 => {
                const v = try bson.copy_value(fa, .{ .array = &.{
                    .{ .doc = &.{.{ .key = "a", .value = .{ .int32 = a } }} },
                    .{ .doc = &.{.{ .key = "b", .value = .{ .string = s } }} },
                } });
                try f_pairs.append(fa, .{ .key = "$or", .value = v });
            },
            7 => {
                const v = try bson.copy_value(fa, .{ .doc = &.{.{ .key = "$exists", .value = .{ .bool = rand.boolean() } }} });
                try f_pairs.append(fa, .{ .key = "tags", .value = v });
            },
            8 => {
                const v = try bson.copy_value(fa, .{ .doc = &.{
                    .{ .key = "$gte", .value = .{ .int32 = a } },
                    .{ .key = "$lt", .value = .{ .int32 = a + 3 } },
                } });
                try f_pairs.append(fa, .{ .key = "a", .value = v });
            },
            else => try f_pairs.append(fa, .{ .key = "missing", .value = .{ .int32 = a } }),
        }
        const filter_doc = bson.Document{ .arena = undefined, .pairs = f_pairs.items };
        for (bytes_list.items) |bytes| {
            var doc = try bson.Document.parse(gpa, bytes);
            defer doc.deinit();
            const tree = try matches(gpa, &filter_doc, &doc);
            const byt = try matches_bytes(gpa, f_pairs.items, bytes);
            if (tree != byt) {
                std.debug.print("case {d}: filter mismatch: tree={} bytes={}\n", .{
                    case,
                    tree,
                    byt,
                });
                return error.ByteMatcherMismatch;
            }
        }
    }
}

/// Public single-value operator matcher, used by $pull and $elemMatch.
pub fn value_matches_operator(
    gpa: std.mem.Allocator,
    op: []const u8,
    value: bson.Value,
    actual: bson.Value,
) QueryError!bool {
    var single: [1]bson.Value = .{actual};
    return match_operator(gpa, parse_op(op), value, single[0..], "", false);
}
