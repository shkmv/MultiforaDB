// The module under Node's own WASI, driven through the same Engine the browser uses.
//
// This exists so a failure can be attributed. `web/src/wasi.js` is hand-written; if
// the engine misbehaves only under it, that is the shim's fault and not the
// database's — and the way to know is to run the same module against a WASI
// implementation nobody here wrote. That argument is about the *WASI* layer, so
// that is the only layer this file replaces: everything above it, the whole
// `mfdb_*` marshalling contract, comes from `web/src/engine.js`. It used to be a
// second copy of that class, which meant every change to the export surface had to
// land twice and the Node copy was the one gating the byte-for-byte comparison.

import { readFileSync } from 'node:fs';
import { WASI } from 'node:wasi';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import { Engine, DB_DIR } from '../src/engine.js';

const here = dirname(fileURLToPath(import.meta.url));
export const wasm_path = join(here, '..', 'public', 'multiforadb.wasm');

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
            // Mounted where the engine will look. Measured, not guessed: uvwasi
            // resolves an absolute path against the preopen whose prefix matches,
            // so the mount name and DB_PATH's directory have to be the same string.
            preopens: { [DB_DIR]: dir },
            returnOnExit: true,
        });
    }

    imports() {
        return this.wasi.getImportObject();
    }

    attach(instance) {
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
