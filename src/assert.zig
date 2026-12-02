//! Assertions that survive the default ReleaseFast build.
//!
//! `std.debug.assert` lowers to `unreachable`. In ReleaseFast (this project's
//! default, see build.zig) that is not a skipped check but a promise to the
//! optimizer that the condition holds. For a durability invariant that might be
//! false, the compiler would then optimize on a false assumption. So the checks
//! below stay active in every optimize mode.
//!
//! Use these for invariants whose violation means the database is already
//! corrupt, where crashing is better than writing wrong bytes to disk. Every
//! current use is on a path that already takes a lock or fsyncs, so the branch
//! costs nothing measurable. Keep `std.debug.assert` for hot inner loops (see
//! index.zig), where the cost is real and a wrong answer is not persisted.

const std = @import("std");

/// Panic unless `ok`. Active in every optimize mode; see the module comment.
pub fn assert(ok: bool) void {
    if (!ok) @panic("multiforadb: assertion failed");
}

/// Panic unless `ok`, naming the invariant that broke. Prefer this where the
/// condition alone does not say what went wrong: the message appears in the
/// crash output, which may be all an operator has.
pub fn assert_msg(ok: bool, comptime message: []const u8) void {
    if (!ok) @panic("multiforadb: assertion failed: " ++ message);
}

test "assert passes on true and is callable in every mode" {
    assert(true);
    assert_msg(true, "trivially true");
    // The failing side cannot be tested in-process: it panics by design.
    // Its behavior is covered by the invariants it guards in db.zig.
    try std.testing.expect(true);
}
