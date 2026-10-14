//! Shared, test-only resolved history for unit and process-crash recovery gates.
const ledger_mod = @import("repl_ledger.zig");
const outcome = @import("repl_outcome.zig");
pub const key = "\x0e\x00\x00\x00\x10_id\x00\x01\x00\x00\x00\x00";
pub const post7 = "\x15\x00\x00\x00\x10_id\x00\x01\x00\x00\x00" ++
    "\x10v\x00\x07\x00\x00\x00\x00";
pub const post8 = "\x15\x00\x00\x00\x10_id\x00\x01\x00\x00\x00" ++
    "\x10v\x00\x08\x00\x00\x00\x00";
pub const post100 = "\x15\x00\x00\x00\x10_id\x00\x01\x00\x00\x00" ++
    "\x10v\x00\x64\x00\x00\x00\x00";
pub const reply = "\x0d\x00\x00\x00\x10ok\x00\x01\x00\x00\x00\x00";
pub const tx_id: [16]u8 = @splat(3);
pub const retry_id: [16]u8 = @splat(4);
pub const coll_a: [16]u8 = @splat(11);
pub const coll_b: [16]u8 = @splat(12);

const creates = [_]outcome.Operation{
    .{
        .action = .create_collection,
        .ns = .{ .db = "d", .coll = "a" },
        .collection_id = coll_a,
        .cluster_time = 1,
        .detail = "\x05\x00\x00\x00\x00",
    },
    .{
        .action = .create_collection,
        .ns = .{ .db = "d", .coll = "b" },
        .collection_id = coll_b,
        .cluster_time = 1,
        .detail = "\x05\x00\x00\x00\x00",
    },
};
const inserts = [_]outcome.Operation{
    .{
        .action = .insert,
        .ns = .{ .db = "d", .coll = "a" },
        .collection_id = coll_a,
        .cluster_time = 2,
        .key = key,
        .post_image = post7,
    },
    .{
        .action = .insert,
        .ns = .{ .db = "d", .coll = "b" },
        .collection_id = coll_b,
        .cluster_time = 2,
        .key = key,
        .post_image = post7,
    },
};
const retry = [_]outcome.Operation{.{
    .action = .replace,
    .ns = .{ .db = "d", .coll = "a" },
    .collection_id = coll_a,
    .cluster_time = 3,
    .key = key,
    .post_image = post8,
}};
const later = [_]outcome.Operation{.{
    .action = .replace,
    .ns = .{ .db = "d", .coll = "a" },
    .collection_id = coll_a,
    .cluster_time = 4,
    .key = key,
    .post_image = post100,
}};

pub fn batch(index: u64) outcome.Batch {
    return switch (index) {
        1 => .{ .cluster_time = 1, .wall_ms = 1, .operations = &creates },
        2 => .{
            .kind = .transaction,
            .cluster_time = 2,
            .wall_ms = 2,
            .operations = &inserts,
            .history = .{
                .mode = .transaction,
                .session_id = tx_id,
                .txn_number = 7,
                .last_use_ms = 2,
                .commit_reply = reply,
            },
        },
        3 => .{
            .cluster_time = 3,
            .wall_ms = 3,
            .operations = &retry,
            .history = .{
                .mode = .retry,
                .session_id = retry_id,
                .txn_number = 8,
                .last_use_ms = 3,
            },
            .statements = &.{.{ .stmt_id = 9, .outcome = .{
                .n = 1,
                .n_modified = 1,
                .doc = post8,
            } }},
        },
        4 => .{ .cluster_time = 4, .wall_ms = 4, .operations = &later },
        else => unreachable,
    };
}

pub fn append(ledger: *ledger_mod.Ledger, index: u64, term: u64) !void {
    var output: [4096]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    const input = batch(index);
    const bytes = try outcome.encode(&output, &scratch, input);
    try ledger.append(.{ .index = index, .term = term }, input.kind, bytes);
    try ledger.sync();
}

pub fn seed(ledger: *ledger_mod.Ledger, count: u64) !void {
    try ledger.save_term_vote(2, @splat(1));
    var index: u64 = 1;
    while (index <= count) : (index += 1) try append(ledger, index, 2);
}
