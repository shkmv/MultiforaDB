//! XxHash3-64, bit-for-bit `std.hash.XxHash3.hash`, with a long-input path
//! that compiles to `vpmuludq`.
//!
//! Zig 0.17's std multiplies the two 32-bit halves of each lane as full u64
//! vectors, which LLVM lowers to a three-multiply emulation per lane: measured
//! at 0.65 GB/s on a 16 KiB record, against 31 GB/s when this repo picked the
//! hash. Every on-disk hash in the repo is this function, so the output must
//! not change -- the test below holds it against std at every length class.
const std = @import("std");

const block_bytes = 64;
const Block = @Vector(8, u64);
const Half = @Vector(8, u32);
const blocks_per_scramble = 1024 / block_bytes;

const prime32_1: u64 = 0x9E3779B1;
const prime32_2: u64 = 0x85EBCA77;
const prime32_3: u64 = 0xC2B2AE3D;
const prime64_1: u64 = 0x9E3779B185EBCA87;
const prime64_2: u64 = 0xC2B2AE3D27D4EB4F;
const prime64_3: u64 = 0x165667B19E3779F9;
const prime64_4: u64 = 0x85EBCA77C2B2AE63;
const prime64_5: u64 = 0x27D4EB2F165667C5;
const prime_mx1: u64 = 0x165667919E3779F9;

const default_secret: [192]u8 = .{
    0xb8, 0xfe, 0x6c, 0x39, 0x23, 0xa4, 0x4b, 0xbe, 0x7c, 0x01, 0x81, 0x2c, 0xf7, 0x21, 0xad, 0x1c,
    0xde, 0xd4, 0x6d, 0xe9, 0x83, 0x90, 0x97, 0xdb, 0x72, 0x40, 0xa4, 0xa4, 0xb7, 0xb3, 0x67, 0x1f,
    0xcb, 0x79, 0xe6, 0x4e, 0xcc, 0xc0, 0xe5, 0x78, 0x82, 0x5a, 0xd0, 0x7d, 0xcc, 0xff, 0x72, 0x21,
    0xb8, 0x08, 0x46, 0x74, 0xf7, 0x43, 0x24, 0x8e, 0xe0, 0x35, 0x90, 0xe6, 0x81, 0x3a, 0x26, 0x4c,
    0x3c, 0x28, 0x52, 0xbb, 0x91, 0xc3, 0x00, 0xcb, 0x88, 0xd0, 0x65, 0x8b, 0x1b, 0x53, 0x2e, 0xa3,
    0x71, 0x64, 0x48, 0x97, 0xa2, 0x0d, 0xf9, 0x4e, 0x38, 0x19, 0xef, 0x46, 0xa9, 0xde, 0xac, 0xd8,
    0xa8, 0xfa, 0x76, 0x3f, 0xe3, 0x9c, 0x34, 0x3f, 0xf9, 0xdc, 0xbb, 0xc7, 0xc7, 0x0b, 0x4f, 0x1d,
    0x8a, 0x51, 0xe0, 0x4b, 0xcd, 0xb4, 0x59, 0x31, 0xc8, 0x9f, 0x7e, 0xc9, 0xd9, 0x78, 0x73, 0x64,
    0xea, 0xc5, 0xac, 0x83, 0x34, 0xd3, 0xeb, 0xc3, 0xc5, 0x81, 0xa0, 0xff, 0xfa, 0x13, 0x63, 0xeb,
    0x17, 0x0d, 0xdd, 0x51, 0xb7, 0xf0, 0xda, 0x49, 0xd3, 0x16, 0x55, 0x26, 0x29, 0xd4, 0x68, 0x9e,
    0x2b, 0x16, 0xbe, 0x58, 0x7d, 0x47, 0xa1, 0xfc, 0x8f, 0xf8, 0xb8, 0xd1, 0x7a, 0xd0, 0x31, 0xce,
    0x45, 0xcb, 0x3a, 0x8f, 0x95, 0x16, 0x04, 0x28, 0xaf, 0xd7, 0xfb, 0xca, 0xbb, 0x4b, 0x40, 0x7e,
};

pub fn hash(seed: u64, input: []const u8) u64 {
    if (input.len <= 240) return std.hash.XxHash3.hash(seed, input);
    return hash_long(seed, input);
}

inline fn load(bytes: []const u8) Block {
    // A `[64]u8` bitcast lowers to eight scalar loads and shuffles here.
    const lanes: *align(1) const Block = @ptrCast(bytes[0..block_bytes]);
    return lanes.*;
}

inline fn round(state: *Block, data: Block, key: Block) void {
    const mixed = data ^ key;
    const lo: Block = @as(Half, @truncate(mixed));
    const hi: Block = @as(Half, @truncate(mixed >> @splat(32)));
    state.* +%= lo *% hi;
    state.* +%= @shuffle(u64, data, undefined, [_]i32{ 1, 0, 3, 2, 5, 4, 7, 6 });
}

inline fn fold(a: u64, b: u64) u64 {
    const wide: [2]u64 = @bitCast(@as(u128, a) *% b);
    return wide[0] ^ wide[1];
}

fn hash_long(seed: u64, input: []const u8) u64 {
    std.debug.assert(input.len > 240);
    var secret: [192]u8 = default_secret;
    if (seed != 0) {
        const seed_block: Block = .{
            seed, 0 -% seed, seed, 0 -% seed, seed, 0 -% seed, seed, 0 -% seed,
        };
        var i: usize = 0;
        while (i < secret.len) : (i += block_bytes) {
            secret[i..][0..block_bytes].* = @bitCast(load(secret[i..]) +% seed_block);
        }
    }
    var keys: [blocks_per_scramble]Block = undefined;
    for (&keys, 0..) |*k, i| k.* = load(secret[i * 8 ..]);
    const scramble_key = load(secret[192 - block_bytes ..]);

    var state: Block = .{
        prime32_3, prime64_1, prime64_2, prime64_3, prime64_4, prime32_2, prime64_5, prime32_1,
    };
    // Every stripe but the one that ends at or past the last byte; the final
    // stripe is always the last 64 bytes, as in the reference.
    const stripes = (input.len - 1) / block_bytes;
    var stripe: usize = 0;
    while (stripe + blocks_per_scramble <= stripes) : (stripe += blocks_per_scramble) {
        inline for (0..blocks_per_scramble) |k| {
            round(&state, load(input[(stripe + k) * block_bytes ..]), keys[k]);
        }
        state ^= state >> @splat(47);
        state ^= scramble_key;
        state *%= @as(Block, @splat(prime32_1));
    }
    var k: usize = 0;
    while (stripe < stripes) : ({
        stripe += 1;
        k += 1;
    }) {
        round(&state, load(input[stripe * block_bytes ..]), keys[k]);
    }
    round(&state, load(input[input.len - block_bytes ..]), load(secret[192 - block_bytes - 7 ..]));
    state ^= load(secret[11..]);

    var result = prime64_1 *% @as(u64, input.len);
    inline for (0..4) |i| result +%= fold(state[i * 2], state[i * 2 + 1]);
    const x = (result ^ (result >> 37)) *% prime_mx1;
    return x ^ (x >> 32);
}

test "xxh3: identical to std at every length class and seed" {
    var bytes: [5000]u8 = undefined;
    var prng = std.Random.DefaultPrng.init(0x5eed);
    prng.random().bytes(&bytes);
    const seeds = [_]u64{ 0, 1, 0xdeadbeef, std.math.maxInt(u64) };
    for (seeds) |seed| {
        var len: usize = 0;
        while (len <= bytes.len) : (len += if (len < 1100) 1 else 61) {
            try std.testing.expectEqual(
                std.hash.XxHash3.hash(seed, bytes[0..len]),
                hash(seed, bytes[0..len]),
            );
        }
    }
}
