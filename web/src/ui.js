// The page. Owns no database state -- the worker does.
//
// Everything here is presentation and the RPC that feeds it. The one piece worth
// reading twice is `dump()`, which colours a wire frame by byte region; that is the
// only place in this project where the palette is teaching rather than styling.

import { LESSONS, TRACKS, lessons_for } from '../lessons/index.js';

const $ = (id) => document.getElementById(id);

// ------------------------------------------------------------------- worker

const worker = new Worker(new URL('./worker.js', import.meta.url), { type: 'module' });
const waiting = new Map();
let next_id = 1;

worker.onmessage = ({ data }) => {
    const entry = waiting.get(data.id);
    if (!entry) return;
    waiting.delete(data.id);
    data.ok ? entry.resolve(data.result) : entry.reject(new Error(data.error));
};

worker.onerror = (event) => {
    say(`the engine failed to start: ${event.message}`, 'bad');
};

/// The payload is nested rather than spread into the envelope.
///
/// Spreading it collides: `call('check', {id: lesson.id})` produced
/// `{id: 7, kind: 'check', id: 'hello'}`, the lesson id won, and the reply came back
/// filed under a request number that never existed -- so the promise sat unresolved
/// and the UI stuck on "running…" with no error anywhere.
function call(kind, payload = {}) {
    const id = next_id++;
    return new Promise((resolve, reject) => {
        waiting.set(id, { resolve, reject });
        worker.postMessage({ id, kind, payload });
    });
}

// -------------------------------------------------------------------- state

let current = 0;
const edited = new Map(); // lesson id -> the learner's own version
const done = new Set();

// -------------------------------------------------------- a markdown subset
//
// Headings, paragraphs, lists, blockquotes, fenced code, `code`, **bold**. A full
// parser would be a dependency, and a lesson needs the shape of a page and nothing
// more. Text is escaped before any markup is introduced.

function esc(text) {
    return text.replace(/[&<>]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;' }[c]));
}

/// Order matters: code first so markup inside a span is left alone, then bold, then
/// italics. Italics run last and can use a naive single-asterisk pair only because
/// bold has already consumed every `**` by that point.
function inline(text) {
    return esc(text)
        .replace(/`([^`]+)`/g, '<code>$1</code>')
        .replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>')
        .replace(/\*([^*]+)\*/g, '<em>$1</em>');
}

function md(source) {
    const out = [];
    // At most one block is open at a time, so there is one of it. Three separate
    // accumulators meant three flushers and a rule at every branch about which two
    // of the three to close.
    let block = null;
    let fence = null;

    const flush = () => {
        if (block === null) return;
        const { kind, lines } = block;
        block = null;
        if (kind === 'p') out.push(`<p>${inline(lines.join(' '))}</p>`);
        else if (kind === 'ul') out.push(`<ul>${lines.map((i) => `<li>${inline(i)}</li>`).join('')}</ul>`);
        else out.push(`<blockquote><p>${inline(lines.join(' '))}</p></blockquote>`);
    };
    const open = (kind, text) => {
        if (block?.kind !== kind) flush();
        (block ??= { kind, lines: [] }).lines.push(text);
    };

    for (const line of source.trim().split('\n')) {
        const trimmed = line.trim();
        if (fence !== null) {
            if (trimmed.startsWith('```')) {
                out.push(`<pre><code>${esc(fence.join('\n'))}</code></pre>`);
                fence = null;
            } else {
                fence.push(line);
            }
        } else if (trimmed.startsWith('```')) {
            flush();
            fence = [];
        } else if (trimmed === '') {
            flush();
        } else if (trimmed.startsWith('## ')) {
            flush();
            out.push(`<h2>${inline(trimmed.slice(3))}</h2>`);
        } else if (trimmed.startsWith('> ')) {
            open('quote', trimmed.slice(2));
        } else if (/^[-*] /.test(trimmed)) {
            open('ul', trimmed.slice(2));
        } else if (block !== null && block.kind !== 'p') {
            // A wrapped line continues the list item or quote line above it.
            block.lines[block.lines.length - 1] += ` ${trimmed}`;
        } else {
            open('p', trimmed);
        }
    }
    flush();
    return out.join('');
}

// ----------------------------------------------------------------- rendering

// The position of each lesson, computed once. `render_navigator` runs on every
// lesson change and used to find it with an `indexOf` inside a nested loop.
const INDEX_OF = new Map(LESSONS.map((lesson, i) => [lesson.id, i]));

function render_navigator() {
    const parts = [];
    for (const track of TRACKS) {
        parts.push(`<p class="track-name">${esc(track.title)}</p>`);
        for (const lesson of lessons_for(track.id)) {
            const i = INDEX_OF.get(lesson.id);
            const classes = ['nav-item'];
            if (i === current) classes.push('is-on');
            if (done.has(lesson.id)) classes.push('is-done');
            // Hex, because everything else in this engine is addressed that way.
            const offset = `0x${i.toString(16).padStart(2, '0')}`;
            parts.push(
                `<button class="${classes.join(' ')}" data-index="${i}" type="button">` +
                `<span class="nav-index">${offset}</span>` +
                `<span>${esc(lesson.title)}</span></button>`,
            );
        }
    }
    $('navigator').innerHTML = parts.join('');
    for (const button of $('navigator').querySelectorAll('.nav-item')) {
        button.onclick = () => show(Number(button.dataset.index));
    }
}

function show(index) {
    current = Math.max(0, Math.min(LESSONS.length - 1, index));
    const lesson = LESSONS[current];
    const track = TRACKS.find((t) => t.id === lesson.track);
    $('lesson-track').textContent = `${track.title} · ${track.blurb}`;
    $('lesson-title').textContent = lesson.title;
    $('prose').innerHTML = md(lesson.prose);
    $('editor').value = edited.get(lesson.id) ?? lesson.code;
    $('prev').disabled = current === 0;
    $('next').disabled = current === LESSONS.length - 1;
    say('');
    $('pane-output').innerHTML = '<p class="empty">Run the snippet.</p>';
    $('pane-wire').innerHTML = '<p class="empty">No frames yet.</p>';
    render_navigator();
    $('lesson').scrollTop = 0;
}

function say(text, kind = '') {
    const el = $('status');
    el.textContent = text;
    el.className = `status ${kind}`;
}

// ------------------------------------------------------- the signature pane
//
// An OP_MSG frame is four things laid end to end: a 16-byte header, a 4-byte flag
// word, a one-byte section kind, then a BSON document. Colouring each region is the
// difference between a wall of hex and a diagram of the protocol.

const REGIONS = [
    { until: 16, cls: 'b-header' },
    { until: 20, cls: 'b-flags' },
    { until: 21, cls: 'b-kind' },
    { until: Infinity, cls: 'b-bson' },
];

function region_of(offset) {
    return REGIONS.find((r) => offset < r.until).cls;
}

const DUMP_WIDTH = 16;

/// Past this many bytes a hexdump has stopped teaching and started scrolling, and
/// it costs a span per byte to render. A lesson that inserts two hundred documents
/// otherwise puts twelve thousand elements into one innerHTML.
const DUMP_LIMIT = 512;

function dump(bytes) {
    const width = DUMP_WIDTH;
    const shown = bytes.subarray(0, DUMP_LIMIT);
    const rows = [];
    for (let i = 0; i < shown.length; i += width) {
        const chunk = shown.subarray(i, i + width);
        const hex = [...chunk]
            .map((b, j) => `<span class="${region_of(i + j)}">${b.toString(16).padStart(2, '0')}</span>`)
            .join(' ');
        const pad = '&nbsp;&nbsp;&nbsp;'.repeat(width - chunk.length);
        const ascii = esc(
            [...chunk].map((b) => (b >= 0x20 && b < 0x7f ? String.fromCharCode(b) : '.')).join(''),
        );
        rows.push(
            `<span class="off">${i.toString(16).padStart(4, '0')}</span>  ` +
            `${hex}${pad}  <span class="ascii">${ascii}</span>`,
        );
    }
    // Said rather than silently truncated: a hexdump that stops without saying so
    // reads as a complete frame that is shorter than it is.
    if (bytes.length > DUMP_LIMIT) {
        rows.push(`<span class="off">    </span>  … ${bytes.length - DUMP_LIMIT} more bytes`);
    }
    return `<pre class="dump">${rows.join('\n')}</pre>`;
}

const LEGEND =
    '<div class="legend">' +
    '<span><i class="b-header">██</i> header (length, requestID, responseTo, opCode)</span>' +
    '<span><i class="b-flags">██</i> flagBits</span>' +
    '<span><i class="b-kind">██</i> section kind</span>' +
    '<span><i class="b-bson">██</i> BSON document</span>' +
    '</div>';

function render_wire(frames) {
    if (!frames.length) {
        $('pane-wire').innerHTML = '<p class="empty">This snippet sent no commands.</p>';
        return;
    }
    const blocks = frames.map((f, i) => {
        const request = new Uint8Array(f.request);
        const reply = new Uint8Array(f.reply);
        return (
            `<div class="frame-block">` +
            `<div class="frame-head"><b>${esc(f.command)}</b>` +
            `<span>#${i + 1} · request ${request.length} B · reply ${reply.length || 0} B</span></div>` +
            dump(request) +
            (reply.length
                ? dump(reply)
                : `<p class="line meta">no reply: the request set moreToCome</p>`) +
            `</div>`
        );
    });
    $('pane-wire').innerHTML = LEGEND + blocks.join('');
}

function render_files(files) {
    if (!files?.length) {
        $('pane-files').innerHTML = '<p class="empty">The database has not been opened yet.</p>';
        return;
    }
    const largest = Math.max(...files.map((f) => f.size), 1);
    const rows = files.map((f) => {
        const is_log = !f.path.endsWith('.data');
        const pct = Math.max(1, (f.size / largest) * 100);
        return (
            `<div class="file-row">` +
            `<div class="file-name"><b>${esc(f.path)}</b>` +
            `<span>${f.size.toLocaleString()} bytes</span></div>` +
            `<div class="meter"><i class="${is_log ? 'log' : ''}" style="width:${pct}%"></i></div>` +
            `</div>`
        );
    });
    $('pane-files').innerHTML =
        rows.join('') +
        '<p class="note">The log holds writes not yet described by a checkpoint ' +
        '(amber). The image is the published, durable copy (teal). A checkpoint moves ' +
        'work from the first to the second and lets the log be truncated.</p>';
}

/// Whether the strip has ever been filled in. The only thing the previous values
/// were remembered for -- a change is already visible as `textContent !== text` --
/// was suppressing the flash on the very first render.
let stats_shown = false;

/// Both panes are fed from the same reply, so they are one operation.
function render_state(state) {
    render_files(state.files);
    render_stats(state.stats, state.files);
    render_storage(state.storage);
}

function render_storage(storage) {
    if (!storage) return;
    const el = $('storage');
    const durable = storage.durable;
    el.className = `storage ${durable ? 'durable' : 'volatile'}`;
    $('storage-label').textContent = durable ? 'persistent' : 'in memory';
    el.title = storage.note;
}

function render_stats(stats, files) {
    if (!stats) return;
    const log = files?.find((f) => !f.path.endsWith('.data'))?.size ?? 0;
    const data = files?.find((f) => f.path.endsWith('.data'))?.size ?? 0;
    const values = {
        'stat-seq': String(stats.seq ?? 0),
        'stat-live': bytes(stats.liveBytes),
        'stat-dead': bytes(stats.deadBytes),
        'stat-log': bytes(log),
        'stat-data': bytes(data),
    };
    for (const [id, text] of Object.entries(values)) {
        const el = $(id);
        if (stats_shown && el.textContent !== text) {
            el.classList.remove('changed');
            void el.offsetWidth; // restart the animation
            el.classList.add('changed');
        }
        el.textContent = text;
    }
    stats_shown = true;
}

function bytes(n) {
    const v = Number(n ?? 0);
    if (v < 1024) return `${v} B`;
    if (v < 1024 * 1024) return `${(v / 1024).toFixed(1)} K`;
    return `${(v / 1024 / 1024).toFixed(1)} M`;
}

function render_output(result) {
    const parts = [];
    if (result.error) {
        const e = result.error;
        const code = e.codeName ?? e.code;
        parts.push(
            `<div class="errbox">${esc(e.message)}${code ? ` <span class="meta">[${esc(String(code))}]</span>` : ''}</div>`,
        );
    }
    for (const line of result.output) parts.push(`<div class="line">${esc(line)}</div>`);
    if (!parts.length) parts.push('<p class="empty">The snippet ran and printed nothing.</p>');
    $('pane-output').innerHTML = parts.join('');
}

// ------------------------------------------------------------------ actions

function pane(name) {
    for (const tab of document.querySelectorAll('.tab')) {
        tab.classList.toggle('is-on', tab.dataset.pane === name);
    }
    for (const el of document.querySelectorAll('.pane')) {
        el.classList.toggle('is-on', el.id === `pane-${name}`);
    }
}

async function run() {
    const lesson = LESSONS[current];
    const source = $('editor').value;
    edited.set(lesson.id, source);
    $('run').disabled = true;
    say('running…');
    try {
        const result = await call('run', { source });
        render_output(result);
        render_wire(result.frames);
        render_state(result);
        pane('output');

        if (result.error) {
            say('the engine refused that', 'bad');
        } else {
            // The check runs in the worker, next to the engine, so it can query the
            // database rather than pattern-match printed output.
            const verdict = await call('check', { id: lesson.id });
            if (verdict === true) {
                done.add(lesson.id);
                render_navigator();
                say('done', 'ok');
            } else {
                say(typeof verdict === 'string' ? verdict : 'ran');
            }
        }
    } catch (err) {
        say(err.message, 'bad');
        $('pane-output').innerHTML = `<div class="errbox">${esc(err.message)}</div>`;
    } finally {
        $('run').disabled = false;
    }
}

async function crash() {
    say('killing the engine…');
    try {
        const state = await call('crash');
        render_state(state);
        pane('files');
        say('killed and reopened — run again to see what survived', 'ok');
    } catch (err) {
        // A failure to reopen is the interesting failure: ground rule 4 is that the
        // database always opens, so this reads as a defect rather than a hiccup.
        say(`could not reopen: ${err.message}`, 'bad');
        $('pane-output').innerHTML =
            `<div class="errbox">The engine did not come back: ${esc(err.message)}</div>`;
        pane('output');
    }
}

async function reset() {
    try {
        const state = await call('reset');
        render_state(state);
        $('pane-output').innerHTML = '<p class="empty">Empty database. Run the snippet.</p>';
        $('pane-wire').innerHTML = '<p class="empty">No frames yet.</p>';
        say('empty database', 'ok');
    } catch (err) {
        say(err.message, 'bad');
    }
}

// -------------------------------------------------------------------- theme

const THEMES = ['auto', 'light', 'dark'];
let theme = 'auto';

function set_theme(name) {
    theme = name;
    document.documentElement.dataset.theme = name === 'auto' ? '' : name;
    document.querySelector('[data-theme-label]').textContent = name;
    try {
        localStorage.setItem('mfdb-theme', name);
    } catch {
        // A page opened without storage still switches, it just does not remember.
    }
}

// ---------------------------------------------------------------------- wire-up

$('run').onclick = run;
$('crash').onclick = crash;
$('reset').onclick = reset;
$('revert').onclick = () => {
    edited.delete(LESSONS[current].id);
    $('editor').value = LESSONS[current].code;
    say('snippet restored');
};
$('prev').onclick = () => show(current - 1);
$('next').onclick = () => show(current + 1);

for (const tab of document.querySelectorAll('.tab')) {
    tab.onclick = () => pane(tab.dataset.pane);
}

$('editor').addEventListener('keydown', (event) => {
    if ((event.metaKey || event.ctrlKey) && event.key === 'Enter') {
        event.preventDefault();
        run();
    }
    if (event.key === 'Tab') {
        event.preventDefault();
        const el = event.target;
        const at = el.selectionStart;
        el.setRangeText('  ', at, el.selectionEnd, 'end');
    }
});

$('theme').onclick = () => set_theme(THEMES[(THEMES.indexOf(theme) + 1) % THEMES.length]);

let stored = 'auto';
try {
    stored = localStorage.getItem('mfdb-theme') ?? 'auto';
} catch {
    // No storage: start from the default rather than a remembered choice.
}
set_theme(stored);

show(0);
say('starting the engine…');
call('boot')
    .then((state) => {
        render_state(state);
        say('engine ready', 'ok');
    })
    .catch((err) => say(err.message, 'bad'));
