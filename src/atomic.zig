//! `std.atomic.Value`, or a plain cell where atomics cannot exist.
//!
//! wasm32 has no 64-bit atomic instructions, so a `std.atomic.Value(u64)` does
//! not compile for `zig build sim`'s wasm module -- and the wasm build is single-threaded,
//! where there is nothing to order. Only `load` and `store` are provided: they
//! are all the 64-bit fields use, and a read-modify-write added later should
//! fail to compile here rather than silently lose its atomicity.

const std = @import("std");
const builtin = @import("builtin");

pub fn Value(comptime T: type) type {
    if (!builtin.single_threaded) return std.atomic.Value(T);
    return struct {
        raw: T,

        const Self = @This();

        pub fn init(value: T) Self {
            return .{ .raw = value };
        }

        pub inline fn load(self: *const Self, comptime _: std.builtin.AtomicOrder) T {
            return self.raw;
        }

        pub inline fn store(self: *Self, value: T, comptime _: std.builtin.AtomicOrder) void {
            self.raw = value;
        }
    };
}
