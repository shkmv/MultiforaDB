// multiforadb core library. Public entry point for tests and the server.

pub const assert = @import("assert.zig");
pub const bson = @import("bson.zig");
pub const wire = @import("wire.zig");
pub const commands = @import("commands.zig");
pub const server = @import("server.zig");
pub const storage = @import("storage.zig");
pub const db = @import("db.zig");
pub const query = @import("query.zig");
pub const update = @import("update.zig");
pub const index = @import("index.zig");
pub const clock = @import("clock.zig");
pub const cursor = @import("cursor.zig");
pub const op = @import("op.zig");
pub const log = @import("log.zig");
pub const feed = @import("feed.zig");
pub const versions = @import("versions.zig");
pub const scram = @import("scram.zig");
pub const auth = @import("auth.zig");
pub const session = @import("session.zig");
pub const pager = @import("pager.zig");
pub const repl_journal = @import("repl_journal.zig");
pub const repl_outcome = @import("repl_outcome.zig");
pub const repl_state = @import("repl_state.zig");
pub const repl_ledger = @import("repl_ledger.zig");
pub const materialization = @import("materialization.zig");

test {
    _ = @import("assert.zig");
    _ = @import("bson.zig");
    _ = @import("wire.zig");
    _ = @import("commands.zig");
    _ = @import("server.zig");
    _ = @import("storage.zig");
    _ = @import("db.zig");
    _ = @import("query.zig");
    _ = @import("update.zig");
    _ = @import("index.zig");
    _ = @import("clock.zig");
    _ = @import("cursor.zig");
    _ = @import("op.zig");
    _ = @import("log.zig");
    _ = @import("feed.zig");
    _ = @import("versions.zig");
    _ = @import("scram.zig");
    _ = @import("auth.zig");
    _ = @import("session.zig");
    _ = @import("pager.zig");
    _ = @import("repl_journal.zig");
    _ = @import("repl_outcome.zig");
    _ = @import("repl_state.zig");
    _ = @import("repl_ledger.zig");
    _ = @import("materialization_test.zig");
}
