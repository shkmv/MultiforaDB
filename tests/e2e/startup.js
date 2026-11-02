const fs = require('fs');
const os = require('os');
const path = require('path');
const { spawn } = require('child_process');

// `exit` can precede pipe delivery. Judge the output after stdio closes, and
// reap a timed-out server before removing files it could still be accessing.
function start_exits(binary, args, timeout_ms = 1500, env = process.env) {
    return new Promise((resolve) => {
        const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'limits-start-'));
        const child = spawn(binary, ['--db', path.join(dir, 's.log'), ...args],
            { stdio: ['ignore', 'pipe', 'pipe'], env });
        let out = '';
        let running = false;
        child.stdout.on('data', (bytes) => { out += bytes; });
        child.stderr.on('data', (bytes) => { out += bytes; });
        const timer = setTimeout(() => {
            if (child.exitCode === null && child.signalCode === null) {
                running = true;
                child.kill('SIGKILL');
            }
        }, timeout_ms);
        child.once('close', (code) => {
            clearTimeout(timer);
            fs.rmSync(dir, { recursive: true, force: true });
            resolve({ code: running ? 'running' : code, out });
        });
    });
}

module.exports = { start_exits };
