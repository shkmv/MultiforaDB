// The CFO -- continuous fuzzing orchestrator, after TigerBeetle's: run the VOPR
// on fresh random seeds for as long as there is time, record every outcome
// against the commit it ran on, and hand back each failing seed as a command
// that reproduces it.
//
//   node tests/sim/cfo.js --minutes 30          random seeds until the budget is spent
//   node tests/sim/cfo.js --count 200 --jobs 8  a fixed number of random seeds
//   node tests/sim/cfo.js --smoke               fixed seeds, short runs: the CI gate
//
// Every result is appended to the log (default zig-out/sim/seeds.jsonl), one JSON
// object per seed: {commit, seed, exit, ok, ms, summary, command}. Failures are
// grouped by their first line with numbers masked, so a hundred seeds hitting one
// bug read as one bug with a hundred reproductions -- the shortest run listed
// first, because it is the cheapest to debug.
//
// Exit status: 0 when every seed passed, 1 otherwise.

import { spawn, execFileSync } from 'node:child_process';
import { appendFileSync, mkdirSync } from 'node:fs';
import { randomBytes } from 'node:crypto';
import { availableParallelism } from 'node:os';
import { dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../..', import.meta.url));
const vopr = fileURLToPath(new URL('./vopr.js', import.meta.url));

function parse_args(argv) {
    const cli = {
        minutes: null,
        count: null,
        smoke: false,
        jobs: Math.max(1, Math.floor(availableParallelism() / 2)),
        timeout_s: 600,
        out: `${root}/zig-out/sim/seeds.jsonl`,
        extra: [],
    };
    for (let i = 0; i < argv.length; i++) {
        const arg = argv[i];
        const value = () => argv[++i];
        if (arg === '--minutes') cli.minutes = Number(value());
        else if (arg === '--count') cli.count = Number(value());
        else if (arg === '--smoke') cli.smoke = true;
        else if (arg === '--jobs') cli.jobs = Number(value());
        else if (arg === '--timeout') cli.timeout_s = Number(value());
        else if (arg === '--out') cli.out = value();
        else if (arg === '--') cli.extra = argv.slice(i + 1), (i = argv.length);
        else {
            console.error(`cfo: unknown argument ${arg}`);
            process.exit(64);
        }
    }
    if (cli.minutes === null && cli.count === null && !cli.smoke) cli.minutes = 10;
    return cli;
}

function commit() {
    try {
        const head = execFileSync('git', ['rev-parse', '--short=12', 'HEAD'], { cwd: root }).toString().trim();
        const dirty = execFileSync('git', ['status', '--porcelain', '--untracked-files=no'], { cwd: root })
            .toString().trim().length > 0;
        return dirty ? `${head}-dirty` : head;
    } catch {
        return 'unknown';
    }
}

/// One seed, in its own process: a trap must not take the orchestrator with it,
/// and a hang must be killable.
function run_seed(seed, args, timeout_s) {
    return new Promise((resolve) => {
        const started = Date.now();
        const child = spawn(process.execPath, [vopr, '--seed', String(seed), ...args], { cwd: root });
        let out = '';
        child.stdout.on('data', (d) => (out += d));
        child.stderr.on('data', (d) => (out += d));
        const timer = setTimeout(() => child.kill('SIGKILL'), timeout_s * 1000);
        child.on('close', (code, signal) => {
            clearTimeout(timer);
            const ms = Date.now() - started;
            const exit = signal ? `timeout` : code;
            const verdict = out.split('\n').find((l) => /^(PASSED|FAILED)/.test(l)) ??
                (signal ? `FAILED timed out after ${timeout_s}s` : `FAILED no verdict: ${out.slice(-300)}`);
            resolve({ seed: String(seed), exit, ok: code === 0, ms, summary: verdict, output: out });
        });
    });
}

function signature(summary) {
    return summary
        .replace(/^FAILED \(exit \d+\) at op \d+: /, '')
        .replace(/\d+/g, 'N')
        .slice(0, 160);
}

async function main() {
    const cli = parse_args(process.argv.slice(2));
    const sha = commit();
    mkdirSync(dirname(cli.out), { recursive: true });

    // Smoke: a fixed set, short enough for every push. The same seeds every
    // time, so a red smoke run is a regression rather than bad luck.
    const smoke_seeds = Array.from({ length: 16 }, (_, i) => BigInt(i + 1));
    const args = cli.smoke ? ['--ops', '300', '--check-determinism', ...cli.extra] : cli.extra;
    const deadline = cli.minutes === null ? Infinity : Date.now() + cli.minutes * 60_000;
    let issued = 0;
    const next_seed = () => {
        if (cli.smoke) return issued < smoke_seeds.length ? smoke_seeds[issued++] : null;
        if (cli.count !== null && issued >= cli.count) return null;
        if (Date.now() >= deadline) return null;
        issued++;
        return randomBytes(8).readBigUInt64LE();
    };

    console.log(`cfo: commit ${sha}, ${cli.jobs} jobs, ` +
        (cli.smoke ? `smoke (${smoke_seeds.length} seeds)` :
            cli.count !== null ? `${cli.count} seeds` : `${cli.minutes} minutes`) +
        `, log ${cli.out}`);

    const results = [];
    const worker = async () => {
        for (let seed = next_seed(); seed !== null; seed = next_seed()) {
            const r = await run_seed(seed, args, cli.timeout_s);
            const command = `node tests/sim/vopr.js --seed ${seed}${args.length ? ` ${args.join(' ')}` : ''}`;
            const record = { commit: sha, seed: r.seed, exit: r.exit, ok: r.ok, ms: r.ms, summary: r.summary, command };
            appendFileSync(cli.out, `${JSON.stringify(record)}\n`);
            results.push(record);
            console.log(`${r.ok ? 'ok  ' : 'FAIL'} seed ${String(seed).padEnd(20)} ${String(r.ms).padStart(6)}ms  ` +
                r.summary.slice(0, 120));
        }
    };
    await Promise.all(Array.from({ length: cli.jobs }, worker));

    const failed = results.filter((r) => !r.ok);
    console.log(`\ncfo: ${results.length} seeds, ${results.length - failed.length} passed, ` +
        `${failed.length} failed (commit ${sha})`);
    const groups = new Map();
    for (const r of failed) {
        const key = `exit ${r.exit}: ${signature(r.summary)}`;
        if (!groups.has(key)) groups.set(key, []);
        groups.get(key).push(r);
    }
    for (const [key, rs] of groups) {
        rs.sort((x, y) => x.ms - y.ms);
        console.log(`\n  ${rs.length}x  ${key}`);
        for (const r of rs.slice(0, 3)) console.log(`        ${r.command} --verbose`);
    }
    process.exit(failed.length === 0 ? 0 : 1);
}

await main();
