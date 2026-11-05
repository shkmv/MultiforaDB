// The module under Node's own WASI, driven through the same Engine the browser uses.
//
// This exists so a failure can be attributed. `tests/wasm/wasi.js` is hand-written; if
// the engine misbehaves only under it, that is the shim's fault and not the
// database's — and the way to know is to run the same module against a WASI
// implementation nobody here wrote. That argument is about the *WASI* layer, so
// that is the only layer this file replaces: everything above it, the whole
// `mfdb_*` marshalling contract, comes from `tests/wasm/engine.js`. It used to be a
// second copy of that class, which meant every change to the export surface had to
// land twice and the Node copy was the one gating the byte-for-byte comparison.

import { readFileSync } from 'node:fs';
import { WASI } from 'node:wasi';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import { Engine, DB_DIR } from './engine.js';

const here = dirname(fileURLToPath(import.meta.url));
const db_prefix = new TextEncoder().encode(DB_DIR + '/');
export const wasm_path = join(here, '..', '..', 'zig-out', 'sim', 'multiforadb.wasm');

/// Node's WASI behind the two methods `Engine.instantiate` asks a host for.
///
/// `initialize` is not a formality on this side: until it runs, every import
/// answers "wasi.start() has not been called" and `mfdb_open` fails inside
/// `path_open`.
class NodeHost {
    constructor(dir) {
        this.wasi = new WASI({
            version: 'preview1',
            args: ['multiforadb'],
            env: {},
            // The engine uses absolute virtual paths; the imports adapter below
            // translates them to paths relative to this preopened directory.
            preopens: { [DB_DIR]: dir },
            returnOnExit: true,
        });
    }

    imports() {
        const imports = this.wasi.getImportObject();
        const functions = imports.wasi_snapshot_preview1;
        // Zig 0.17 opens without SYMLINK_FOLLOW. Node's WASI then correctly
        // refuses absolute paths with NOTCAPABLE. Adapt only the path spelling;
        // Node's own implementation still enforces rights and performs all I/O.
        const paths = {
            path_open: [[0, 2, 3]],
            path_filestat_get: [[0, 2, 3]],
            path_filestat_set_times: [[0, 2, 3]],
            path_create_directory: [[0, 1, 2]],
            path_unlink_file: [[0, 1, 2]],
            path_remove_directory: [[0, 1, 2]],
            path_rename: [[0, 1, 2], [3, 4, 5]],
        };
        for (const [name, positions] of Object.entries(paths)) {
            const original = functions[name];
            if (!original) continue;
            functions[name] = (...args) => {
                for (const [fd, ptr, len] of positions) this.relative_path(args, fd, ptr, len);
                return original(...args);
            };
        }
        return imports;
    }

    relative_path(args, fd, ptr, len) {
        if (args[fd] !== 3) return;
        const bytes = new Uint8Array(this.instance.exports.memory.buffer, args[ptr], args[len]);
        if (bytes.length < db_prefix.length) return;
        if (!db_prefix.every((byte, index) => bytes[index] === byte)) return;
        args[ptr] += db_prefix.length;
        args[len] -= db_prefix.length;
    }

    attach(instance) {
        this.instance = instance;
        this.wasi.initialize(instance);
    }
}

/// Instantiate the module with `dir` mounted as the database directory.
export async function load(dir, module = null) {
    const source = module ?? readFileSync(wasm_path);
    // No MemoryFS: the files are real ones on the host, so `Engine.files()`
    // legitimately has nothing to report here.
    return Engine.instantiate(source, { fs: null, host: new NodeHost(dir) });
}
