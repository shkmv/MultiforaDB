// The page. Owns no database state -- the worker does.
//
// Everything here is presentation and the RPC that feeds it. Three parts are worth
// reading twice:
//
//   dump()      colours a wire frame by byte region. A palette as a diagram.
//   render_tape() the engine's accounting, to scale. See the comment there for why
//               it is built from liveBytes/deadBytes and the log size rather than
//               from the two file sizes.
//   progress    kept in localStorage, because the crash lesson tells the reader to
//               reload the page and a tutorial that forgets where you were when you
//               follow its own instruction is worse than one with no progress at all.

import { LESSONS, REFERENCE, TRACKS, lessons_for } from '../lessons/index.js';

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

/// Lesson id -> 'done' (passed on their own) or 'helped' (solution revealed).
/// Two states rather than one because a progress mark that cannot tell them apart is
/// a lie, and this page has enough numbers in it to be believed about.
const status = new Map();

const STORE = 'mfdb-tutorial-v1';

function save() {
    try {
        localStorage.setItem(STORE, JSON.stringify({
            status: [...status],
            edited: [...edited],
            at: LESSONS[current]?.id ?? null,
        }));
    } catch {
        // A page opened without storage still works, it just does not remember.
    }
}

function load() {
    let saved = null;
    try {
        saved = JSON.parse(localStorage.getItem(STORE) ?? 'null');
    } catch {
        return null;
    }
    if (!saved) return null;
    for (const [id, state] of saved.status ?? []) status.set(id, state);
    for (const [id, source] of saved.edited ?? []) edited.set(id, source);
    return saved.at ?? null;
}

// -------------------------------------------------------- a markdown subset
//
// Headings, paragraphs, lists, blockquotes, fenced code, `code`, **bold**. A full
// parser would be a dependency, and a lesson needs the shape of a page and nothing
// more. Text is escaped before any markup is introduced.

function esc(text) {
    return String(text).replace(/[&<>]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;' }[c]));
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

// ----------------------------------------------------------------- the rail

const INDEX_OF = new Map(LESSONS.map((lesson, i) => [lesson.id, i]));

/// ○ not passed, ◐ passed with the solution shown, ● passed on your own.
const MARKS = { none: '○', helped: '◐', done: '●' };

function render_rail() {
    const parts = [];
    for (const track of TRACKS) {
        parts.push(`<p class="track-name">${esc(track.title)}</p>`);
        for (const lesson of lessons_for(track.id)) {
            const i = INDEX_OF.get(lesson.id);
            const state = status.get(lesson.id) ?? 'none';
            const classes = ['nav-item'];
            if (i === current) classes.push('is-on');
            if (state === 'done') classes.push('is-done');
            if (state === 'helped') classes.push('is-helped');
            parts.push(
                `<button class="${classes.join(' ')}" data-index="${i}" type="button">` +
                `<span class="nav-mark">${MARKS[state]}</span>` +
                `<span>${esc(lesson.title)}</span></button>`,
            );
        }
    }
    $('rail').innerHTML = parts.join('');
    for (const button of $('rail').querySelectorAll('.nav-item')) {
        button.onclick = () => show(Number(button.dataset.index));
    }
    render_progress();
}

function render_progress() {
    // Counts what was passed unaided. A bar that counted revealed solutions would
    // flatter the reader and tell them nothing.
    const done = [...status.values()].filter((s) => s === 'done').length;
    $('progress-done').textContent = String(done);
    $('progress-total').textContent = String(LESSONS.length);
    $('progress-bar').style.width = `${(done / LESSONS.length) * 100}%`;
    $('progress').title = `${done} of ${LESSONS.length} passed without revealing the solution`;
}

// --------------------------------------------------------------- the lesson

function show(index, { push = true } = {}) {
    current = Math.max(0, Math.min(LESSONS.length - 1, index));
    const lesson = LESSONS[current];
    const track = TRACKS.find((t) => t.id === lesson.track);

    // The track name alone. The blurb is already the rail's heading, and repeating
    // it here filled two lines of an eyebrow with text nobody reads twice.
    $('lesson-track').textContent = track.title;
    $('lesson-title').textContent = lesson.title;
    $('lesson-goal').textContent = lesson.goal ?? '';
    $('prose').innerHTML = md(lesson.prose);
    $('editor').value = edited.get(lesson.id) ?? lesson.code;
    $('prev').disabled = current === 0;
    $('next').disabled = current === LESSONS.length - 1;

    render_task(lesson);
    say('');
    $('pane-output').innerHTML = '<p class="empty">Run the snippet.</p>';
    $('pane-wire').innerHTML = '<p class="empty">No frames yet.</p>';
    render_rail();
    $('lesson').scrollTop = 0;
    if (push && location.hash !== `#${lesson.id}`) {
        history.replaceState(null, '', `#${lesson.id}`);
    }
    save();
}

function render_task(lesson) {
    const box = $('task');
    if (!lesson.task) {
        box.hidden = true;
        return;
    }
    box.hidden = false;
    $('task-body').innerHTML = inline(lesson.task);

    const state = status.get(lesson.id) ?? 'none';
    const label = $('task-state');
    label.className = 'task-state';
    if (state === 'done') {
        label.textContent = 'passed';
        label.classList.add('is-done');
    } else if (state === 'helped') {
        label.textContent = 'solution shown';
        label.classList.add('is-helped');
    } else {
        label.textContent = 'not yet';
    }

    $('task-feedback').hidden = true;
    $('hint').disabled = !lesson.hint;
    $('solution').disabled = !lesson.solution;
    $('solution').textContent = 'Reveal the solution';
}

function feedback(text, kind) {
    const box = $('task-feedback');
    box.hidden = false;
    box.className = `task-feedback is-${kind}`;
    box.innerHTML = inline(text);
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

/// Past this many bytes a hexdump has stopped teaching and started scrolling, and it
/// costs a span per byte to render. A lesson that inserts three hundred documents
/// otherwise puts thousands of elements into one innerHTML.
const DUMP_LIMIT = 512;

function dump(bytes) {
    const shown = bytes.subarray(0, DUMP_LIMIT);
    const rows = [];
    for (let i = 0; i < shown.length; i += DUMP_WIDTH) {
        const chunk = shown.subarray(i, i + DUMP_WIDTH);
        const hex = [...chunk]
            .map((b, j) => `<span class="${region_of(i + j)}">${b.toString(16).padStart(2, '0')}</span>`)
            .join(' ');
        const pad = '&nbsp;&nbsp;&nbsp;'.repeat(DUMP_WIDTH - chunk.length);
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
    '<span><i class="b-header">████</i>header</span>' +
    '<span><i class="b-flags">████</i>flagBits</span>' +
    '<span><i class="b-kind">████</i>section kind</span>' +
    '<span><i class="b-bson">████</i>BSON document</span>' +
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
            '<div class="frame-block">' +
            `<div class="frame-head"><b>${esc(f.command)}</b>` +
            `<span>#${i + 1} · request ${request.length} B · reply ${reply.length || 0} B</span></div>` +
            dump(request) +
            (reply.length
                ? dump(reply)
                : '<p class="line meta">no reply: the request set moreToCome</p>') +
            '</div>'
        );
    });
    $('pane-wire').innerHTML = LEGEND + blocks.join('');
}

// -------------------------------------------------------------- storage view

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
            '<div class="file-row">' +
            `<div class="file-name"><b>${esc(f.path)}</b>` +
            `<span>${f.size.toLocaleString()} bytes</span></div>` +
            `<div class="meter"><i class="${is_log ? 'log' : ''}" style="width:${pct}%"></i></div>` +
            '</div>'
        );
    });
    $('pane-files').innerHTML =
        rows.join('') +
        '<p class="note">The log (amber) holds writes no checkpoint has described yet — ' +
        'exactly what a crash replays. The image (teal) is the published copy, and it is ' +
        '<b>pre-allocated</b>: its size is 16 MiB from the first write and stays there, so ' +
        'the number to watch inside it is how much is live rather than how large it is. ' +
        'A checkpoint moves work from the log into the image and truncates the log to its ' +
        '16-byte header.</p>';
}

/// The tape: the engine's accounting, to scale.
///
/// Built from `liveBytes`, `deadBytes` and the LOG's size -- deliberately not from
/// the two file sizes. The data file is pre-allocated at 16 MiB (measured: it reads
/// 16777216 from the first write and never moves), so a bar scaled by file size would
/// show one enormous constant block beside a sliver and teach the opposite of the
/// truth. These three numbers do move, and they are the three the storage lessons ask
/// the reader to watch.
/// A log file that holds no records is still 16 bytes of header -- measured: that is
/// exactly what a checkpoint truncates it to. Counting those bytes as a tail drew a
/// bar filled entirely amber on an empty database, directly under a note reading
/// "nothing to replay". The header is not content, so it is not on the tape.
const LOG_HEADER_BYTES = 16;

function render_tape(stats, files) {
    if (!stats) return;
    const log_file = files?.find((f) => !f.path.endsWith('.data'))?.size ?? 0;
    const tail = Math.max(0, log_file - LOG_HEADER_BYTES);
    const live = Number(stats.liveBytes ?? 0);
    const dead = Number(stats.deadBytes ?? 0);
    const total = live + dead + tail;

    // An empty database gets an empty bar rather than an arbitrary one.
    const pct = (n) => (total === 0 || n === 0 ? 0 : Math.max(1.5, (n / total) * 100));
    $('seg-live').style.width = `${pct(live)}%`;
    $('seg-dead').style.width = `${pct(dead)}%`;
    $('seg-log').style.width = `${pct(tail)}%`;

    set_value('tape-seq', String(stats.seq ?? 0));
    set_value('tape-live', bytes(live));
    set_value('tape-dead', bytes(dead));
    set_value('tape-log', bytes(tail));

    // The note earns its place by changing rather than decorating.
    $('tape-note').textContent = tail > 0
        ? 'the amber tail is what a crash replays'
        : 'nothing to replay: the log holds no records';
}

/// Whether the tape has ever been filled in. The only thing the previous values were
/// remembered for -- a change is already visible as `textContent !== text` -- was
/// suppressing the flash on the very first render.
let tape_shown = false;

function set_value(id, text) {
    const el = $(id);
    if (tape_shown && el.textContent !== text) {
        el.classList.remove('changed');
        void el.offsetWidth; // restart the animation
        el.classList.add('changed');
    }
    el.textContent = text;
}

function render_storage(storage) {
    if (!storage) return;
    const el = $('storage');
    el.className = `storage ${storage.durable ? 'durable' : 'volatile'}`;
    $('storage-label').textContent = storage.durable ? 'persistent' : 'in memory';
    el.title = storage.note;
}

/// Both views are fed from the same reply, so they are one operation.
function render_state(state) {
    render_files(state.files);
    render_tape(state.stats, state.files);
    render_storage(state.storage);
    tape_shown = true;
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
            `<div class="errbox">${esc(e.message)}` +
            `${code ? ` <span class="meta">[${esc(String(code))}]</span>` : ''}</div>`,
        );
    }
    for (const line of result.output) parts.push(`<div class="line">${esc(line)}</div>`);
    if (!parts.length) parts.push('<p class="empty">The snippet ran and printed nothing.</p>');
    $('pane-output').innerHTML = parts.join('');
}

// --------------------------------------------------------------- reference

function render_reference() {
    const groups = REFERENCE.map((group) => {
        const rows = group.rows
            .map(([name, note]) =>
                `<div class="ref-row"><b>${esc(name)}</b><span>${esc(note)}</span></div>`)
            .join('');
        return (
            '<div class="ref-group">' +
            `<h3>${esc(group.group)}</h3>` +
            (group.note ? `<p class="ref-note">${esc(group.note)}</p>` : '') +
            rows +
            '</div>'
        );
    });
    $('pane-docs').innerHTML = groups.join('');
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
            if (lesson.task) feedback('The snippet did not finish. The Output pane has the error.', 'miss');
        } else {
            // The check runs in the worker, next to the engine, so it can query the
            // database rather than pattern-match printed output.
            const verdict = await call('check', { id: lesson.id });
            if (verdict === true) {
                // Only promote to `done` -- a lesson already solved with the solution
                // shown stays `helped`, because it was.
                if (status.get(lesson.id) !== 'helped') status.set(lesson.id, 'done');
                render_rail();
                render_task(lesson);
                say('done', 'ok');
                if (lesson.task) feedback('That is it. The next lesson builds on it.', 'hint');
            } else {
                say('ran — the task is not done yet');
                if (typeof verdict === 'string') feedback(verdict, 'miss');
            }
        }
    } catch (err) {
        say(err.message, 'bad');
        $('pane-output').innerHTML = `<div class="errbox">${esc(err.message)}</div>`;
    } finally {
        $('run').disabled = false;
        save();
    }
}

async function crash() {
    say('killing the engine…');
    try {
        const state = await call('crash');
        render_state(state);
        pane('files');
        say('killed and reopened — Run again to see what survived', 'ok');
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

// ------------------------------------------------------------------- wire-up

$('run').onclick = run;
$('crash').onclick = crash;
$('reset').onclick = reset;
$('revert').onclick = () => {
    edited.delete(LESSONS[current].id);
    $('editor').value = LESSONS[current].code;
    say('snippet restored');
    save();
};
$('prev').onclick = () => show(current - 1);
$('next').onclick = () => show(current + 1);

$('hint').onclick = () => {
    const lesson = LESSONS[current];
    if (lesson.hint) feedback(lesson.hint, 'hint');
};

$('solution').onclick = () => {
    const lesson = LESSONS[current];
    if (!lesson.solution) return;
    $('editor').value = lesson.solution;
    edited.set(lesson.id, lesson.solution);
    // Recorded as helped rather than passed, and not upgraded to passed by running
    // it afterwards. The reader can still see the answer; the progress bar just does
    // not claim they found it.
    if (status.get(lesson.id) !== 'done') status.set(lesson.id, 'helped');
    render_rail();
    render_task(lesson);
    feedback('The solution is in the editor. Run it, then read what changed.', 'hint');
    say('solution revealed');
    save();
};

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

window.addEventListener('hashchange', () => {
    const id = location.hash.slice(1);
    if (INDEX_OF.has(id)) show(INDEX_OF.get(id), { push: false });
});

let stored_theme = 'auto';
try {
    stored_theme = localStorage.getItem('mfdb-theme') ?? 'auto';
} catch {
    // No storage: start from the default rather than a remembered choice.
}
set_theme(stored_theme);

render_reference();

// A hash wins over the remembered place, so a link to a lesson opens that lesson.
const remembered = load();
const from_hash = location.hash.slice(1);
show(INDEX_OF.get(INDEX_OF.has(from_hash) ? from_hash : remembered) ?? 0);

say('starting the engine…');
call('boot')
    .then((state) => {
        render_state(state);
        say('engine ready', 'ok');
    })
    .catch((err) => say(err.message, 'bad'));
