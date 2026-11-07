//! MongoDB wire protocol — OP_MSG framing, request parsing, reply building.
//! All integers are little-endian. A message is:
//!   int32 messageLength | int32 requestID | int32 responseTo | int32 opCode
//!   [OP_MSG only] uint32 flagBits | sectionKind(0x00 body | 0x01 sequence) ...

const std = @import("std");
const bson = @import("bson.zig");

pub const op_code_msg: i32 = 2013;
pub const op_code_query: i32 = 2004;
/// OP_COMPRESSED (2012) wraps another message: `[originalOpcode i32]
/// [uncompressedSize i32][compressorId u8][payload]`.
pub const op_code_compressed: i32 = 2012;

/// The compressor ids MongoDB assigns. Only `zlib` is offered, and that is a
/// negotiation rather than a gap: `snappy` is not in Zig's standard library at
/// all and `std.compress.zstd` only *decompresses*, so accepting either would be
/// promising a reply this server cannot produce. A client that offers neither
/// zlib nor nothing simply gets an uncompressed connection, which is what the
/// handshake exists to arrange.
pub const Compressor = enum(u8) {
    noop = 0,
    snappy = 1,
    zlib = 2,
    zstd = 3,

    pub fn from_name(name: []const u8) ?Compressor {
        if (std.mem.eql(u8, name, "zlib")) return .zlib;
        if (std.mem.eql(u8, name, "noop")) return .noop;
        return null;
    }
};

/// Unwrap an OP_COMPRESSED body into the message it carries. The caller frees.
///
/// The uncompressed size is the client's claim, so it is a *bound* and not a
/// trust: a header saying 2 GB must not make this server allocate 2 GB, which is
/// why it is checked against the same maximum an uncompressed message is.
pub fn decompress(gpa: std.mem.Allocator, bytes: []const u8) ![]u8 {
    if (bytes.len < 16 + 9) return error.InvalidMessage;
    const original: i32 = std.mem.readInt(i32, bytes[16..20], .little);
    const size: u32 = std.mem.readInt(u32, bytes[20..24], .little);
    const id: u8 = bytes[24];
    if (size > max_message_size) return error.MessageTooLarge;
    const payload = bytes[25..];

    // The rebuilt message needs its own 16-byte header, and it carries the
    // *original* opcode -- the compression is a transport detail the rest of the
    // server never sees.
    var out = try gpa.alloc(u8, 16 + size);
    errdefer gpa.free(out);
    @memcpy(out[0..12], bytes[0..12]);
    std.mem.writeInt(i32, out[12..16], original, .little);
    std.mem.writeInt(u32, out[0..4], @intCast(out.len), .little);

    // The id is the client's byte: an unknown one is refused, never cast.
    const compressor = std.enums.fromInt(Compressor, id) orelse return error.UnsupportedCompressor;
    switch (compressor) {
        .noop => {
            if (payload.len != size) return error.InvalidMessage;
            @memcpy(out[16..], payload);
        },
        .zlib => {
            var in: std.Io.Reader = .fixed(payload);
            // At least one window, which `Decompress.init` asserts -- 4096 was
            // the other half of the same mistake the compressor made, and the
            // other assert only ReleaseSafe checks.
            var decomp_buf: [std.compress.flate.max_window_len]u8 = undefined;
            var decomp: std.compress.flate.Decompress = .init(&in, .zlib, &decomp_buf);
            // `readSliceAll`, not `readSliceShort`: the uncompressed size is
            // exact, so a short read is a truncated payload rather than a partial
            // one to loop over.
            decomp.reader.readSliceAll(out[16..]) catch return error.InvalidMessage;
        },
        // Offered to nobody, so reaching this means a client compressed with
        // something the handshake did not agree on.
        .snappy, .zstd => return error.UnsupportedCompressor,
    }
    return out;
}

/// Wrap a finished message in OP_COMPRESSED. The caller frees.
pub fn compress(gpa: std.mem.Allocator, message: []const u8, id: Compressor) ![]u8 {
    if (message.len < 16) return error.InvalidMessage;
    const original: i32 = std.mem.readInt(i32, message[12..16], .little);
    const body = message[16..];

    var packed_body: std.ArrayListUnmanaged(u8) = .empty;
    defer packed_body.deinit(gpa);
    switch (id) {
        .noop => try packed_body.appendSlice(gpa, body),
        .zlib => {
            // **A buffered output writer, which is the whole of the bug that
            // panicked here.** `Compress.init` asserts `output.buffer.len > 8`,
            // and an `Allocating` writer starts with none -- so this aborted in
            // ReleaseSafe while ReleaseFast ran the same test green. A fixed
            // writer over a heap slice has a buffer by construction.
            //
            // Sized for the worst case rather than the expected one: deflate can
            // exceed its input on incompressible data, and the bound zlib itself
            // documents is input + 0.1% + 12 bytes. The header and footer are on
            // top of that.
            const cap = body.len + body.len / 1000 + 64;
            const scratch = try gpa.alloc(u8, cap);
            defer gpa.free(scratch);
            var w: std.Io.Writer = .fixed(scratch);
            var window: [std.compress.flate.max_window_len]u8 = undefined;
            var comp: std.compress.flate.Compress = try .init(
                &w,
                &window,
                .zlib,
                // Level 6, zlib's own default and what a driver expects to be
                // talking to.
                std.compress.flate.Compress.Options.level_6,
            );
            try comp.writer.writeAll(body);
            try comp.finish();
            try packed_body.appendSlice(gpa, w.buffered());
        },
        .snappy, .zstd => return error.UnsupportedCompressor,
    }

    var out = try gpa.alloc(u8, 16 + 9 + packed_body.items.len);
    errdefer gpa.free(out);
    @memcpy(out[4..12], message[4..12]);
    std.mem.writeInt(i32, out[12..16], op_code_compressed, .little);
    std.mem.writeInt(i32, out[16..20], original, .little);
    std.mem.writeInt(u32, out[20..24], @intCast(body.len), .little);
    out[24] = @backingInt(id);
    @memcpy(out[25..], packed_body.items);
    std.mem.writeInt(u32, out[0..4], @intCast(out.len), .little);
    return out;
}
pub const op_code_reply: i32 = 1; // OP_REPLY; 2001 is OP_UPDATE

pub const max_message_size: usize = 48 * 1024 * 1024;
pub const max_bson_object_size: i32 = 16 * 1024 * 1024;

pub const Seq = struct {
    name: []const u8,
    docs: []bson.Document,
};

/// A parsed request message. Owns the body document and all sequence
/// documents via `arena` plus each document's own arena.
pub const Message = struct {
    arena: std.heap.ArenaAllocator,
    request_id: u32,
    flags: u32,
    op_code: i32,
    body: bson.Document,
    seqs: []const Seq,

    /// OP_MSG flagBits: bit 0 checksumPresent, bit 1 moreToCome, bit 16
    /// exhaustAllowed.
    pub const flag_more_to_come: u32 = 1 << 1;

    /// Whether the client declared it will not read a reply to this request
    /// (unacknowledged writes, `endSessions`). Answering one anyway leaves an
    /// unread reply in the socket and desyncs every later command on the
    /// connection -- see the handler in server.zig.
    pub fn more_to_come(self: *const Message) bool {
        return self.flags & flag_more_to_come != 0;
    }

    fn parse_doc(gpa: std.mem.Allocator, bytes: []const u8, borrow: bool) !bson.Document {
        if (borrow) return bson.Document.parse_borrowed(gpa, bytes);
        return bson.Document.parse(gpa, bytes);
    }

    pub fn parse(gpa: std.mem.Allocator, bytes: []const u8) !Message {
        if (bytes.len < 16) return error.InvalidMessage;
        const total: u32 = std.mem.readInt(u32, bytes[0..4], .little);
        if (total != bytes.len or total < 16) return error.InvalidMessage;
        const op_code: i32 = std.mem.readInt(i32, bytes[12..16], .little);
        if (op_code == op_code_msg) {
            return parse_msg(gpa, bytes, false);
        }
        if (op_code == op_code_query) {
            return parse_query(gpa, bytes);
        }
        return error.UnsupportedOpCode;
    }

    /// `parse`, with an OP_MSG's keys and strings borrowed from `bytes`, which
    /// must outlive the message (`bson.Document.parse_borrowed`).
    pub fn parse_borrowed(gpa: std.mem.Allocator, bytes: []const u8) !Message {
        if (bytes.len < 16) return error.InvalidMessage;
        const op_code: i32 = std.mem.readInt(i32, bytes[12..16], .little);
        if (op_code != op_code_msg) return parse(gpa, bytes);
        const total: u32 = std.mem.readInt(u32, bytes[0..4], .little);
        if (total != bytes.len) return error.InvalidMessage;
        return parse_msg(gpa, bytes, true);
    }

    fn parse_msg(gpa: std.mem.Allocator, bytes: []const u8, borrow: bool) !Message {
        if (bytes.len < 21) return error.InvalidMessage; // header, flags, one section kind
        const flags: u32 = std.mem.readInt(u32, bytes[16..20], .little);

        var arena = std.heap.ArenaAllocator.init(gpa);
        errdefer arena.deinit();

        var idx: usize = 20;
        var body: ?bson.Document = null;
        var seqs: std.ArrayListUnmanaged(Seq) = .empty;
        errdefer seqs.deinit(arena.allocator());

        // Every successfully parsed document owns its own arena allocated
        // from gpa. If parsing fails partway, they must all be freed —
        // the message arena cleanup alone leaks them.
        var parsed_docs: std.ArrayListUnmanaged(bson.Document) = .empty;
        defer parsed_docs.deinit(gpa);
        errdefer {
            for (parsed_docs.items) |*d| d.deinit();
        }

        while (idx < bytes.len) {
            const kind = bytes[idx];
            idx += 1;
            switch (kind) {
                0x00 => {
                    if (body != null) return error.InvalidMessage; // only one body
                    if (idx + 4 > bytes.len) return error.InvalidMessage;
                    const doc_len: u32 = std.mem.readInt(u32, bytes[idx..][0..4], .little);
                    if (doc_len < 5 or doc_len > bytes.len - idx) return error.InvalidMessage;
                    const parsed = try parse_doc(gpa, bytes[idx..], borrow);
                    try parsed_docs.append(gpa, parsed);
                    if (parsed.pairs.len == 0) return error.InvalidMessage;
                    body = parsed;
                    idx += doc_len;
                },
                0x01 => {
                    if (idx + 4 > bytes.len) return error.InvalidMessage;
                    const size: u32 = std.mem.readInt(u32, bytes[idx..][0..4], .little);
                    if (size < 5 or size > bytes.len - idx) return error.InvalidMessage;
                    const seq_end = idx + size;
                    var name_end = idx + 4;
                    while (name_end < seq_end and bytes[name_end] != 0) name_end += 1;
                    if (name_end >= seq_end) return error.InvalidMessage;
                    const name = bytes[idx + 4 .. name_end];
                    var doc_idx = name_end + 1;
                    var docs: std.ArrayListUnmanaged(bson.Document) = .empty;
                    errdefer docs.deinit(arena.allocator());
                    while (doc_idx < seq_end) {
                        if (doc_idx + 4 > seq_end) return error.InvalidMessage;
                        const doc_len: u32 = std.mem.readInt(u32, bytes[doc_idx..][0..4], .little);
                        if (doc_len < 5 or doc_len > seq_end - doc_idx) return error.InvalidMessage;
                        const parsed = try parse_doc(gpa, bytes[doc_idx..], borrow);
                        try parsed_docs.append(gpa, parsed);
                        try docs.append(arena.allocator(), parsed);
                        doc_idx += doc_len;
                    }
                    try seqs.append(arena.allocator(), .{
                        .name = try arena.allocator().dupe(u8, name),
                        .docs = try docs.toOwnedSlice(arena.allocator()),
                    });
                    idx = seq_end;
                },
                else => return error.InvalidMessage,
            }
        }

        // Trailing CRC32C checksum, if present, is skipped by not consuming
        // it — we treat it as part of the message length and ignore it.

        return .{
            .arena = arena,
            .request_id = std.mem.readInt(u32, bytes[4..8], .little),
            .flags = flags,
            .op_code = op_code_msg,
            .body = body orelse return error.InvalidMessage,
            .seqs = seqs.items,
        };
    }

    /// OP_QUERY — legacy framing, still used by drivers for the initial
    /// handshake commands. Layout: flags | fullCollectionName(cstring) |
    /// numberToSkip | numberToReturn | query BSON doc.
    fn parse_query(gpa: std.mem.Allocator, bytes: []const u8) !Message {
        var arena = std.heap.ArenaAllocator.init(gpa);
        errdefer arena.deinit();

        var idx: usize = 20;
        if (idx + 1 > bytes.len) return error.InvalidMessage;
        while (idx < bytes.len and bytes[idx] != 0) idx += 1; // skip flags, ns is a cstring after flags
        if (idx >= bytes.len) return error.InvalidMessage;
        idx += 1;
        // numberToSkip + numberToReturn
        if (idx + 8 + 4 > bytes.len) return error.InvalidMessage; // and the body's length
        idx += 8;
        const doc_len: u32 = std.mem.readInt(u32, bytes[idx..][0..4], .little);
        if (doc_len < 5 or doc_len > bytes.len - idx) return error.InvalidMessage;
        const body = try bson.Document.parse(gpa, bytes[idx..]);
        if (body.pairs.len == 0) return error.InvalidMessage;

        return .{
            .arena = arena,
            .request_id = std.mem.readInt(u32, bytes[4..8], .little),
            .flags = std.mem.readInt(u32, bytes[16..20], .little),
            .op_code = op_code_query,
            .body = body,
            .seqs = &.{},
        };
    }

    pub fn deinit(self: *Message) void {
        for (self.seqs) |seq| {
            for (seq.docs) |*doc| doc.deinit();
        }
        self.body.deinit();
        self.arena.deinit();
    }

    /// The command name is the first field of the command document.
    pub fn command_name(self: *const Message) []const u8 {
        return self.body.pairs[0].key;
    }

    /// Database from the `$db` field (present in OP_MSG commands).
    pub fn db_name(self: *const Message) ?[]const u8 {
        const v = bson.get_pair(self.body.pairs, "$db") orelse return null;
        return switch (v) {
            .string => |s| s,
            else => null,
        };
    }

    /// A logical session id: a UUID, so 16 bytes of binary subtype 4.
    pub const SessionId = [16]u8;

    /// Every way an `lsid` can be malformed, named after what is wrong rather
    /// than after the error the caller will send: the codes belong to the
    /// command layer, which is where they were measured.
    pub const LsidError = error{
        LsidNotDocument,
        LsidUnknownField,
        LsidIdMissing,
        LsidIdNotBinary,
        LsidIdNotUuid,
        LsidIdWrongLength,
        LsidInternalSession,
        LsidTxnNumberWithoutTxnUuid,
    };

    /// The logical session id, or null when the command carries no `lsid`.
    ///
    /// An accessor over the command envelope, like `db_name`: called from
    /// dispatch, never from `parse`, because a malformed session id is a
    /// command that gets an error reply and not a connection that gets torn
    /// down.
    ///
    /// The fields it tolerates were measured against mongod 8.3.7, not
    /// recalled, and the measurement contradicted the assumption it was
    /// written on. mongod does *not* ignore unknown fields inside `lsid` --
    /// it answers IDLUnknownField -- and it does accept `uid`, the hash of
    /// the credentials that own the session, which a driver sends as soon as
    /// authentication is on. Both matter to us: the first because tolerating
    /// what the server rejects is the kind of divergence that only shows up
    /// under a driver nobody tested, the second because M7 would otherwise
    /// break every command.
    pub fn lsid(self: *const Message) LsidError!?SessionId {
        const v = bson.get_pair(self.body.pairs, "lsid") orelse return null;
        const doc = switch (v) {
            .doc => |d| d,
            else => return error.LsidNotDocument,
        };

        var id: ?bson.Binary = null;
        var has_txn_number = false;
        var has_txn_uuid = false;
        for (doc) |pair| {
            if (std.mem.eql(u8, pair.key, "id")) {
                id = switch (pair.value) {
                    .binary => |b| b,
                    else => return error.LsidIdNotBinary,
                };
            } else if (std.mem.eql(u8, pair.key, "uid")) {
                // Accepted and ignored: it identifies the user a session
                // belongs to, and this server has exactly one.
            } else if (std.mem.eql(u8, pair.key, "txnNumber")) {
                has_txn_number = true;
            } else if (std.mem.eql(u8, pair.key, "txnUUID")) {
                has_txn_uuid = true;
            } else {
                return error.LsidUnknownField;
            }
        }

        // A `txnNumber` inside the session id is not the retryable-write one
        // outside it: together with `txnUUID` the two name an *internal*
        // session, which only exists to run a transaction on another
        // session's behalf. Neither can mean anything here, and mongod
        // refuses them on a standalone too.
        if (has_txn_number and !has_txn_uuid) return error.LsidTxnNumberWithoutTxnUuid;
        if (has_txn_uuid) return error.LsidInternalSession;

        const bin = id orelse return error.LsidIdMissing;
        if (bin.subtype != 4) return error.LsidIdNotUuid;
        if (bin.data.len != 16) return error.LsidIdWrongLength;
        return bin.data[0..16].*;
    }

    /// Documents of a batch argument (`documents`, `updates`, `deletes`).
    /// Drivers send them either as an OP_MSG document sequence or as an array
    /// inside the command body; callers should not have to care which. The
    /// result borrows this message's storage — never deinit the documents.
    pub fn batch(self: *Message, name: []const u8) BatchError![]const bson.Document {
        for (self.seqs) |seq| {
            if (std.mem.eql(u8, seq.name, name) and seq.docs.len > 0) return seq.docs;
        }
        const arr = switch (bson.get_pair(self.body.pairs, name) orelse return error.MissingBatch) {
            .array => |a| a,
            else => return error.BatchNotArray,
        };
        const docs = try self.arena.allocator().alloc(bson.Document, arr.len);
        for (arr, 0..) |item, i| {
            docs[i] = switch (item) {
                // Pairs are borrowed from the body document, which owns the
                // arena; these views must never be deinited.
                .doc => |pairs| .{ .arena = undefined, .pairs = pairs },
                else => return error.BatchElementNotDoc,
            };
        }
        attach_raw(self.body.raw, name, docs);
        return docs;
    }

    /// Give each element of the body's `name` array the bytes it was parsed
    /// from, when the body has them (`bson.Document.raw`): the driver sends an
    /// insert's documents inside the body, not as a sequence, and without this
    /// every one was re-encoded. Each gets its own bytes or none; the body was
    /// validated when it was parsed, so the walk only has to find its way.
    fn attach_raw(body: []const u8, name: []const u8, docs: []bson.Document) void {
        if (body.len < 5) return;
        var i: usize = 4;
        while (i < body.len - 1) {
            const tag = body[i];
            i += 1;
            const key = bson.element_key(body, &i) orelse return;
            if (tag != 0x04 or !std.mem.eql(u8, key, name)) {
                bson.skip_value(body, &i, tag) catch return;
                continue;
            }
            if (i + 4 > body.len) return;
            const array_end = i + std.mem.readInt(u32, body[i..][0..4], .little) - 1;
            var j = i + 4;
            var n: usize = 0;
            while (j < array_end) : (n += 1) {
                const element_tag = body[j];
                j += 1;
                _ = bson.element_key(body, &j) orelse return;
                if (element_tag != 0x03 or n >= docs.len or j + 4 > body.len) return;
                const len = std.mem.readInt(u32, body[j..][0..4], .little);
                if (len > body.len - j) return;
                docs[n].raw = body[j..][0..len];
                j += len;
            }
            if (n != docs.len) for (docs) |*d| {
                d.raw = &.{};
            };
            return;
        }
    }
};

pub const BatchError = error{
    MissingBatch, // no sequence and no body field of that name
    BatchNotArray, // body field is present but not an array
    BatchElementNotDoc, // an array element is not a document
    OutOfMemory,
};

/// Builder for a command reply document. Strings for keys and values must
/// live long enough — allocate them from `arena()`.
pub const Reply = struct {
    arena: std.heap.ArenaAllocator,
    pairs: std.ArrayListUnmanaged(bson.Pair),

    pub fn init(gpa: std.mem.Allocator) Reply {
        return .{
            .arena = std.heap.ArenaAllocator.init(gpa),
            .pairs = .empty,
        };
    }

    pub fn deinit(self: *Reply) void {
        self.pairs.deinit(self.arena.allocator());
        self.arena.deinit();
    }

    /// Ready this reply for the next request on the same connection. The
    /// arena keeps up to a megabyte of pages instead of handing them back and
    /// asking for fresh ones on every command -- and no more, or one large
    /// reply pinned its peak for the life of a pooled connection.
    pub fn reset(self: *Reply) void {
        _ = self.arena.reset(.{ .retain_with_limit = 1 << 20 });
        // Resetting the arena invalidated every allocation made from it,
        // including the pairs buffer — so drop it rather than reusing the
        // (now dangling) capacity. Regrowing it just bumps the arena
        // pointer through memory we already hold.
        self.pairs = .empty;
    }

    pub fn arena_alloc(self: *Reply) std.mem.Allocator {
        return self.arena.allocator();
    }

    pub fn put(self: *Reply, key: []const u8, value: bson.Value) !void {
        const key_owned = try self.arena.allocator().dupe(u8, key);
        try self.pairs.append(self.arena.allocator(), .{ .key = key_owned, .value = value });
    }

    pub fn put_ok(self: *Reply) !void {
        try self.put("ok", .{ .double = 1.0 });
    }

    pub fn put_error(self: *Reply, code: i32, code_name: []const u8, message: []const u8) !void {
        try self.put("ok", .{ .double = 0.0 });
        try self.put("errmsg", .{ .string = try self.arena.allocator().dupe(u8, message) });
        try self.put("code", .{ .int32 = code });
        try self.put("codeName", .{ .string = try self.arena.allocator().dupe(u8, code_name) });
    }

    /// Serialize this reply as a full OP_MSG message.
    pub fn build(
        self: *Reply,
        gpa: std.mem.Allocator,
        request_id: u32,
        response_to: u32,
        out: *std.ArrayListUnmanaged(u8),
    ) !void {
        try write_message(gpa, request_id, response_to, 0, self.pairs.items, out);
    }
};

/// Serialize `reply` into `out` as the answer to `msg`, or report that there is
/// none to send.
///
/// Answers `false` when the request set `moreToCome`. That is fire-and-forget: the
/// driver will not read a reply, so sending one leaves it unread in the socket and
/// every later command on that connection reads the wrong one. The command still
/// runs -- only the reply is suppressed.
///
/// This is not an obscure corner. The Node driver sends `endSessions` with
/// `writeConcern: {w: 0}` when a client closes, and every unacknowledged write uses
/// the same mechanism. Ignoring the flag desynced the connection on first use,
/// which surfaced as an unrelated-looking timeout on the *next* command:
///
///   insert crud-v1.coll ... Command failed, durationMS: 8004,
///   failure: 'connection 2 to 127.0.0.1:27222 timed out'
///
/// The engine was answering in microseconds the whole time; the driver was waiting
/// for a reply it had already been sent, out of order.
///
/// Here rather than in each front-end because it is a property of the protocol,
/// not of the transport -- and because the request id must only advance when a
/// reply is actually sent, which a caller that has to remember both rules will
/// eventually get wrong in one of them.
pub fn finish(
    gpa: std.mem.Allocator,
    msg: *const Message,
    reply: *Reply,
    request_id: u32,
    out: *std.ArrayListUnmanaged(u8),
) !bool {
    if (msg.op_code == op_code_msg and msg.more_to_come()) return false;
    out.clearRetainingCapacity();
    if (msg.op_code == op_code_query) {
        try write_reply_query(gpa, request_id, msg.request_id, reply.pairs.items, out);
    } else {
        try reply.build(gpa, request_id, msg.request_id, out);
    }
    return true;
}

/// Write the 16-byte message header with a zero length placeholder. Returns
/// the offset `end_message` needs to patch the length in.
fn begin_message(
    gpa: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    request_id: u32,
    response_to: u32,
    op_code: i32,
) !usize {
    const len_pos = out.items.len;
    var header: [16]u8 = undefined;
    std.mem.writeInt(u32, header[0..4], 0, .little); // patched by end_message
    std.mem.writeInt(u32, header[4..8], request_id, .little);
    std.mem.writeInt(u32, header[8..12], response_to, .little);
    std.mem.writeInt(i32, header[12..16], op_code, .little);
    try out.appendSlice(gpa, &header);
    return len_pos;
}

/// Patch in the total length of the message started at `len_pos`.
///
/// The bound is `max_message_size`, the same 48 MiB we advertise to drivers as
/// `maxMessageSizeBytes`, not `maxInt(u32)`. A reply past what we told the
/// client to expect is not a large reply, it is a desynchronized connection:
/// the driver reads the length, refuses or mis-frames it, and every later
/// command on that socket reads the wrong bytes. Failing here turns that into
/// one honest error on the request that caused it.
///
/// Reachable today: nothing caps how many documents a `find` puts in its single
/// batch, so ~3000 documents of 16 KiB clears 48 MB. The cursor batch budget
/// makes it unreachable, which is the point of keeping this as the backstop.
fn end_message(out: *std.ArrayListUnmanaged(u8), len_pos: usize) !void {
    const total = out.items.len - len_pos;
    if (total > max_message_size) return error.MessageTooLarge;
    std.mem.writeInt(u32, out.items[len_pos..][0..4], @intCast(total), .little);
}

/// Serialize an OP_MSG reply: header + flags + single body section.
/// What a client is told about a request whose body would not parse.
///
/// Measured against mongod 8.3.7: a document nested past its limit answers
/// `Overflow` (15), "BSONObj exceeds maximum nested object depth in element with
/// field name '<path>'". The path is left out here -- this parser knows the
/// depth it stopped at and not the field chain that got there, and a sentence
/// that names the wrong field is worse than one that names none.
///
/// Everything else a body can fail on is `InvalidBSON` (22), which is mongod's
/// code for bytes it cannot read as a document.
pub fn parse_error_code(err: anyerror) i32 {
    return if (err == error.BsonTooDeep) 15 else 22;
}

pub fn parse_error_name(err: anyerror) []const u8 {
    return if (err == error.BsonTooDeep) "Overflow" else "InvalidBSON";
}

pub fn parse_error_text(err: anyerror) []const u8 {
    return if (err == error.BsonTooDeep)
        "BSONObj exceeds maximum nested object depth"
    else
        "the request body is not a readable BSON document";
}

pub fn write_message(
    gpa: std.mem.Allocator,
    request_id: u32,
    response_to: u32,
    flags: u32,
    body: []const bson.Pair,
    out: *std.ArrayListUnmanaged(u8),
) !void {
    const len_pos = try begin_message(gpa, out, request_id, response_to, op_code_msg);
    var flag_bytes: [4]u8 = undefined;
    std.mem.writeInt(u32, &flag_bytes, flags, .little);
    try out.appendSlice(gpa, &flag_bytes);
    try out.append(gpa, 0x00); // single body section
    try bson.write_doc(body, gpa, out);
    try end_message(out, len_pos);
}

/// Serialize an OP_REPLY (legacy): header + responseFlags | cursorID |
/// startingFrom | numberReturned + one document. Used only to answer
/// OP_QUERY handshake requests.
pub fn write_reply_query(
    gpa: std.mem.Allocator,
    request_id: u32,
    response_to: u32,
    body: []const bson.Pair,
    out: *std.ArrayListUnmanaged(u8),
) !void {
    const len_pos = try begin_message(gpa, out, request_id, response_to, op_code_reply);
    // responseFlags | cursorID | startingFrom | numberReturned
    var reply_fields: [20]u8 = @splat(0);
    std.mem.writeInt(i32, reply_fields[16..20], 1, .little); // numberReturned = 1
    try out.appendSlice(gpa, &reply_fields);
    try bson.write_doc(body, gpa, out);
    try end_message(out, len_pos);
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const testing = std.testing;

test "reply serializes to a parseable message" {
    var reply = Reply.init(testing.allocator);
    defer reply.deinit();
    try reply.put_ok();
    try reply.put("version", .{ .string = "4.4.0" });

    var out: std.ArrayListUnmanaged(u8) = .empty;
    defer out.deinit(testing.allocator);
    try reply.build(testing.allocator, 1, 42, &out);

    // Parse the reply as if it were a request — body section only.
    var msg = try Message.parse(testing.allocator, out.items);
    defer msg.deinit();
    try testing.expectEqual(@as(u32, 1), msg.request_id);
    try testing.expectEqualStrings("ok", msg.command_name());
    try testing.expectEqual(@as(f64, 1.0), msg.body.get("ok").?.double);
    try testing.expectEqualStrings("4.4.0", msg.body.get("version").?.string);
    try testing.expectEqual(@as(usize, 0), msg.seqs.len);
}

/// An OP_MSG carrying one body section, for tests that care about the command
/// envelope rather than about framing.
fn fake_op_msg(gpa: std.mem.Allocator, pairs: []const bson.Pair) !Message {
    var doc: std.ArrayListUnmanaged(u8) = .empty;
    defer doc.deinit(gpa);
    try bson.write_doc(pairs, gpa, &doc);

    var buf: std.ArrayListUnmanaged(u8) = .empty;
    defer buf.deinit(gpa);
    try buf.appendSlice(gpa, &[_]u8{ 0, 0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 0xDD, 0x07, 0, 0, 0, 0, 0, 0 });
    try buf.append(gpa, 0x00);
    try buf.appendSlice(gpa, doc.items);
    std.mem.writeInt(u32, buf.items[0..4], @intCast(buf.items.len), .little);
    return Message.parse(gpa, buf.items);
}

test "a session id is read out of a command" {
    const uuid = @as([16]u8, @splat(0xAB));
    var msg = try fake_op_msg(testing.allocator, &.{
        .{ .key = "ping", .value = .{ .int32 = 1 } },
        .{ .key = "lsid", .value = .{ .doc = &.{
            .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = &uuid } } },
        } } },
    });
    defer msg.deinit();
    try testing.expectEqual(uuid, (try msg.lsid()).?);
}

test "a command with no lsid has no session" {
    var msg = try fake_op_msg(testing.allocator, &.{.{ .key = "ping", .value = .{ .int32 = 1 } }});
    defer msg.deinit();
    try testing.expect((try msg.lsid()) == null);
}

test "a session id carrying a user hash is still a session id" {
    // `uid` arrives as soon as authentication is on (M7). Rejecting it as an
    // unknown field would break every command the moment that lands, which is
    // exactly the kind of divergence a measurement against a real server is
    // for -- mongod 8.3.7 answers ok:1 to this.
    const uuid = @as([16]u8, @splat(0x11));
    var msg = try fake_op_msg(testing.allocator, &.{
        .{ .key = "ping", .value = .{ .int32 = 1 } },
        .{ .key = "lsid", .value = .{ .doc = &.{
            .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = &uuid } } },
            .{ .key = "uid", .value = .{ .binary = .{
                .subtype = 0,
                .data = &@as([32]u8, @splat(0)),
            } } },
        } } },
    });
    defer msg.deinit();
    try testing.expectEqual(uuid, (try msg.lsid()).?);
}

test "every malformed session id is named" {
    const uuid = @as([16]u8, @splat(0x22));
    const cases = [_]struct { want: anyerror, lsid: bson.Value }{
        .{ .want = error.LsidNotDocument, .lsid = .{ .int32 = 5 } },
        .{ .want = error.LsidIdMissing, .lsid = .{ .doc = &.{} } },
        .{ .want = error.LsidIdNotBinary, .lsid = .{ .doc = &.{
            .{ .key = "id", .value = .{ .string = "nope" } },
        } } },
        .{ .want = error.LsidIdNotUuid, .lsid = .{ .doc = &.{
            .{ .key = "id", .value = .{ .binary = .{ .subtype = 0, .data = &uuid } } },
        } } },
        .{ .want = error.LsidIdWrongLength, .lsid = .{ .doc = &.{
            .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = uuid[0..15] } } },
        } } },
        .{ .want = error.LsidUnknownField, .lsid = .{ .doc = &.{
            .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = &uuid } } },
            .{ .key = "bogus", .value = .{ .int32 = 1 } },
        } } },
        .{ .want = error.LsidTxnNumberWithoutTxnUuid, .lsid = .{ .doc = &.{
            .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = &uuid } } },
            .{ .key = "txnNumber", .value = .{ .int64 = 1 } },
        } } },
        .{ .want = error.LsidInternalSession, .lsid = .{ .doc = &.{
            .{ .key = "id", .value = .{ .binary = .{ .subtype = 4, .data = &uuid } } },
            .{ .key = "txnUUID", .value = .{ .binary = .{ .subtype = 4, .data = &uuid } } },
        } } },
    };
    for (cases) |c| {
        var msg = try fake_op_msg(testing.allocator, &.{
            .{ .key = "ping", .value = .{ .int32 = 1 } },
            .{ .key = "lsid", .value = c.lsid },
        });
        defer msg.deinit();
        try testing.expectError(c.want, msg.lsid());
    }
}

test "a message survives a compression round trip, and a lie about its size does not" {
    // The round trip is the whole claim: what comes out of `decompress` must be
    // byte-identical to what went into `compress`, carrying the *original*
    // opcode -- compression is a transport detail the rest of the server never
    // sees.
    //
    // Mutation check: write `op_code_compressed` into the rebuilt header instead
    // of the original and the opcode assertion fails; drop the size check and the
    // second half of this test allocates whatever a client claims.
    // Built here rather than through `fake_op_msg`, because the round trip needs
    // the *bytes*, and a parsed `Message` does not keep them.
    var doc: std.ArrayListUnmanaged(u8) = .empty;
    defer doc.deinit(testing.allocator);
    try bson.write_doc(&.{
        .{ .key = "ping", .value = .{ .int32 = 1 } },
        .{ .key = "pad", .value = .{ .string = "0123456789abcdef0123456789abcdef" } },
    }, testing.allocator, &doc);
    var raw: std.ArrayListUnmanaged(u8) = .empty;
    defer raw.deinit(testing.allocator);
    try raw.appendSlice(testing.allocator, &[_]u8{ 0, 0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 0xDD, 0x07, 0, 0, 0, 0, 0, 0 });
    try raw.append(testing.allocator, 0x00);
    try raw.appendSlice(testing.allocator, doc.items);
    std.mem.writeInt(u32, raw.items[0..4], @intCast(raw.items.len), .little);
    const original = raw.items;

    for ([_]Compressor{ .noop, .zlib }) |id| {
        const wrapped = try compress(testing.allocator, original, id);
        defer testing.allocator.free(wrapped);
        try testing.expectEqual(
            @as(i32, op_code_compressed),
            std.mem.readInt(i32, wrapped[12..16], .little),
        );
        try testing.expectEqual(@as(u32, @intCast(wrapped.len)), std.mem.readInt(u32, wrapped[0..4], .little));

        const back = try decompress(testing.allocator, wrapped);
        defer testing.allocator.free(back);
        try testing.expectEqualSlices(u8, original, back);
        // And it parses as the message it was.
        var parsed = try Message.parse(testing.allocator, back);
        defer parsed.deinit();
        try testing.expectEqual(@as(i32, op_code_msg), parsed.op_code);
    }

    // **The uncompressed size is a claim, not a fact.** A header naming more than
    // this server accepts uncompressed must be refused before anything is
    // allocated for it.
    const wrapped = try compress(testing.allocator, original, .noop);
    defer testing.allocator.free(wrapped);
    var forged = try testing.allocator.dupe(u8, wrapped);
    defer testing.allocator.free(forged);
    std.mem.writeInt(u32, forged[20..24], max_message_size + 1, .little);
    try testing.expectError(error.MessageTooLarge, decompress(testing.allocator, forged));

    // A compressor this server does not have is refused rather than guessed at.
    try testing.expectError(error.UnsupportedCompressor, compress(testing.allocator, original, .snappy));
    var wrong = try testing.allocator.dupe(u8, wrapped);
    defer testing.allocator.free(wrong);
    wrong[24] = @backingInt(Compressor.snappy);
    try testing.expectError(error.UnsupportedCompressor, decompress(testing.allocator, wrong));
    // An id no compressor has: one unauthenticated packet used to crash the server.
    wrong[24] = 7;
    try testing.expectError(error.UnsupportedCompressor, decompress(testing.allocator, wrong));
}

test "frames too short for their own fields are refused, not read past" {
    var msg: [16]u8 = .{ 16, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0xDD, 0x07, 0, 0 };
    try testing.expectError(error.InvalidMessage, Message.parse(testing.allocator, &msg));
    // OP_QUERY: flags, "a\0", numberToSkip + numberToReturn, and no body length.
    var query: [16 + 4 + 2 + 8]u8 = @splat(0);
    std.mem.writeInt(u32, query[0..4], query.len, .little);
    std.mem.writeInt(i32, query[12..16], op_code_query, .little);
    query[20] = 'a';
    try testing.expectError(error.InvalidMessage, Message.parse(testing.allocator, &query));
}

test "reject non-OP_MSG non-OP_QUERY opcodes" {
    var buf: [20]u8 = undefined;
    std.mem.writeInt(u32, buf[0..4], 20, .little);
    std.mem.writeInt(i32, buf[12..16], 2005, .little); // OP_GET_MORE
    try testing.expectError(error.UnsupportedOpCode, Message.parse(testing.allocator, &buf));
}

test "broken message with a parsed body section does not leak" {
    // Build a valid body section followed by a garbage section; the body
    // document must be freed on the error path.
    var doc_buf: std.ArrayListUnmanaged(u8) = .empty;
    defer doc_buf.deinit(testing.allocator);
    try bson.write_doc(&.{.{ .key = "ping", .value = .{ .int32 = 1 } }}, testing.allocator, &doc_buf);

    var msg: std.ArrayListUnmanaged(u8) = .empty;
    defer msg.deinit(testing.allocator);
    try msg.appendSlice(testing.allocator, &[_]u8{ 0, 0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 0xDD, 0x07, 0, 0, 0, 0, 0, 0 });
    try msg.append(testing.allocator, 0x00);
    try msg.appendSlice(testing.allocator, doc_buf.items);
    try msg.append(testing.allocator, 0x7F); // invalid section kind
    std.mem.writeInt(u32, msg.items[0..4], @intCast(msg.items.len), .little);

    try testing.expectError(error.InvalidMessage, Message.parse(testing.allocator, msg.items));
    // testing.allocator flags any leaked body document arena here.
}

test "parse OP_QUERY handshake" {
    var out: std.ArrayListUnmanaged(u8) = .empty;
    defer out.deinit(testing.allocator);
    // header (opcode 2004) + flags + ns cstring + skip/return + query doc
    var msg_buf: std.ArrayListUnmanaged(u8) = .empty;
    defer msg_buf.deinit(testing.allocator);
    try msg_buf.appendSlice(testing.allocator, &[_]u8{ 0, 0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 0xD4, 0x07, 0, 0, 0, 0, 0, 0 });
    try msg_buf.appendSlice(testing.allocator, "admin.$cmd");
    try msg_buf.append(testing.allocator, 0);
    try msg_buf.appendSlice(testing.allocator, &[_]u8{ 0, 0, 0, 0, 1, 0, 0, 0 }); // skip=0, return=1
    try bson.write_doc(&.{.{ .key = "isMaster", .value = .{ .int32 = 1 } }}, testing.allocator, &msg_buf);
    std.mem.writeInt(u32, msg_buf.items[0..4], @intCast(msg_buf.items.len), .little);

    var msg = try Message.parse(testing.allocator, msg_buf.items);
    defer msg.deinit();
    try testing.expectEqual(@as(i32, op_code_query), msg.op_code);
    try testing.expectEqualStrings("isMaster", msg.command_name());
}

test "a reply past the advertised message size fails to build" {
    // The guard exists because exceeding it desynchronizes the connection
    // rather than merely making one reply large, so it must be an error return
    // and not a truncation. One oversized string is the cheapest way past it
    // without allocating 48 MB of documents.
    const gpa = testing.allocator;
    var reply = Reply.init(gpa);
    defer reply.deinit();

    const big = try reply.arena_alloc().alloc(u8, max_message_size + 1);
    @memset(big, 'x');
    try reply.put_ok();
    try reply.put("payload", .{ .string = big });

    var out: std.ArrayListUnmanaged(u8) = .empty;
    defer out.deinit(gpa);
    try testing.expectError(error.MessageTooLarge, reply.build(gpa, 1, 1, &out));

    // And a reply comfortably inside the bound still builds, so the guard is
    // not simply rejecting everything.
    var small = Reply.init(gpa);
    defer small.deinit();
    try small.put_ok();
    out.clearRetainingCapacity();
    try small.build(gpa, 1, 1, &out);
    try testing.expect(out.items.len < max_message_size);
}
