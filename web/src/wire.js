// OP_MSG framing: the same bytes a driver puts on the wire.
//
// The engine's front door is `commands.dispatch`, which takes a parsed
// wire.Message. Getting there needs a 16-byte header, a 4-byte flag word, a
// section kind and a BSON document -- and that is the whole protocol for every
// command the playground sends. Writing it out rather than hiding it behind a
// driver is the point: the wire pane in a lesson shows these exact bytes, and the
// advanced lessons build the frame themselves.

export const OP_MSG = 2013;
export const OP_QUERY = 2004;
export const OP_REPLY = 2001;

/// flagBits bit 1: the client will not read a reply. Unacknowledged writes and
/// endSessions use it, and answering one anyway desyncs the connection -- see the
/// long comment on the same flag in src/server.zig.
export const FLAG_MORE_TO_COME = 1 << 1;

/// Frame one command document as OP_MSG with a single body section (kind 0).
export function encode(bson, command, { request_id = 1, flags = 0 } = {}) {
    const body = bson.serialize(command);
    const frame = new Uint8Array(16 + 4 + 1 + body.length);
    const view = new DataView(frame.buffer);
    view.setUint32(0, frame.length, true);
    view.setUint32(4, request_id, true);
    view.setUint32(8, 0, true); // responseTo: zero on a request
    view.setInt32(12, OP_MSG, true);
    view.setUint32(16, flags, true);
    frame[20] = 0x00; // section kind 0: body
    frame.set(body, 21);
    return frame;
}

/// Pull the header and the body document back out of a reply frame.
export function decode(bson, frame) {
    if (frame.length < 16) throw new Error(`reply frame too short: ${frame.length} bytes`);
    const view = new DataView(frame.buffer, frame.byteOffset, frame.byteLength);
    const header = {
        length: view.getUint32(0, true),
        request_id: view.getUint32(4, true),
        response_to: view.getUint32(8, true),
        op_code: view.getInt32(12, true),
    };
    if (header.length !== frame.length) {
        throw new Error(`declared length ${header.length} != ${frame.length} received`);
    }
    if (header.op_code === OP_REPLY) {
        // Legacy OP_REPLY: 20 bytes of reply fields, then one document.
        return { header, flags: 0, body: bson.deserialize(frame.subarray(36)) };
    }
    if (header.op_code !== OP_MSG) throw new Error(`unexpected opCode ${header.op_code}`);
    const flags = view.getUint32(16, true);
    const kind = frame[20];
    if (kind !== 0) throw new Error(`unexpected first section kind ${kind}`);
    return { header, flags, body: bson.deserialize(frame.subarray(21)) };
}

/// A hexdump for the wire pane.
export function hexdump(frame, { width = 16 } = {}) {
    const lines = [];
    for (let i = 0; i < frame.length; i += width) {
        const chunk = frame.subarray(i, i + width);
        const hex = [...chunk].map((b) => b.toString(16).padStart(2, '0')).join(' ');
        const ascii = [...chunk]
            .map((b) => (b >= 0x20 && b < 0x7f ? String.fromCharCode(b) : '.'))
            .join('');
        lines.push(`${i.toString(16).padStart(4, '0')}  ${hex.padEnd(width * 3 - 1)}  ${ascii}`);
    }
    return lines.join('\n');
}
