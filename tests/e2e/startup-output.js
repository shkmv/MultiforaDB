const assert = require('assert');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { start_exits } = require('./startup');

(async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'startup-output-gate-'));
    try {
        const delayed = path.join(dir, 'delayed');
        fs.writeFileSync(delayed, `#!/usr/bin/env node
const { spawn } = require('child_process');
spawn(process.execPath, ['-e', "setTimeout(() => process.stderr.write('127.0.0.1 remedy\\n'), 150)"],
    { stdio: ['ignore', 'ignore', process.stderr] });
process.exit(1);
`, { mode: 0o700 });
        const result = await start_exits(delayed, []);
        assert.strictEqual(result.code, 1);
        assert.match(result.out, /127\.0\.0\.1 remedy/);
        console.log('PASS startup output is collected after exit until stdio closes');

        const running = path.join(dir, 'running');
        fs.writeFileSync(running, '#!/usr/bin/env node\nsetInterval(() => {}, 1000);\n',
            { mode: 0o700 });
        assert.strictEqual((await start_exits(running, [], 100)).code, 'running');
        console.log('PASS timed-out process is reaped before cleanup');
    } finally {
        fs.rmSync(dir, { recursive: true, force: true });
    }
})().catch((error) => { console.error(error); process.exitCode = 1; });
