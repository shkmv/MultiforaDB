//! Explicit experimental Engine format identity. This is not a replication topology.
//! Legacy standalone files never acquire this identity implicitly.
const std = @import("std");

pub const Identity = struct {
    cluster: [16]u8,
    member: [16]u8,
    generation: [16]u8,

    pub const encoded_len = 48;

    pub fn validate(self: Identity) !void {
        if (!uuid_valid(self.cluster) or !uuid_valid(self.member) or
            !uuid_valid(self.generation)) return error.InvalidMaterializationIdentity;
    }

    pub fn encode(self: Identity) [encoded_len]u8 {
        var bytes: [encoded_len]u8 = undefined;
        @memcpy(bytes[0..16], &self.cluster);
        @memcpy(bytes[16..32], &self.member);
        @memcpy(bytes[32..48], &self.generation);
        return bytes;
    }

    pub fn matches(self: Identity, bytes: []const u8) bool {
        const expected = self.encode();
        return std.mem.eql(u8, &expected, bytes);
    }
};

pub fn uuid_valid(uuid: [16]u8) bool {
    return !std.mem.allEqual(u8, &uuid, 0);
}
