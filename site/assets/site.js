// MultiforaDB site: the hero's field, copy keys and the client switcher. No dependencies.

// Copy keys: the command is the <code> beside the button.
document.querySelectorAll('[data-copy]').forEach((btn) => {
  const label = btn.textContent;
  btn.addEventListener('click', async () => {
    const code = btn.parentElement.querySelector('code');
    try {
      await navigator.clipboard.writeText(code.textContent.trim());
      btn.textContent = btn.dataset.done || 'Copied';
    } catch {
      getSelection().selectAllChildren(code); // clipboard refused: leave it selected for ⌘C
      btn.textContent = btn.dataset.fail || 'Selected';
    }
    setTimeout(() => { btn.textContent = label; }, 1600);
  });
});

// Switcher tabs: without script every panel shows in order.
document.querySelectorAll('[data-switch]').forEach((root) => {
  const tabs = [...root.querySelectorAll('[role="tab"]')];
  const show = (tab, focus) => {
    tabs.forEach((t) => {
      const on = t === tab;
      t.setAttribute('aria-selected', on);
      t.tabIndex = on ? 0 : -1;
      document.getElementById(t.getAttribute('aria-controls')).hidden = !on;
    });
    if (focus) tab.focus();
  };
  tabs.forEach((t, i) => {
    t.addEventListener('click', () => show(t, false));
    t.addEventListener('keydown', (e) => {
      const d = { ArrowRight: 1, ArrowLeft: -1 }[e.key];
      if (d) { e.preventDefault(); show(tabs[(i + d + tabs.length) % tabs.length], true); }
    });
  });
  show(tabs[0], false);
});

// The field: three drivers' OP_MSG frames, drawn as characters on an 8x16 cell,
// converging into the one file they all write.
const field = document.querySelector('[data-field]');
if (field) {
  const canvas = field.querySelector('canvas');
  const ctx = canvas.getContext('2d');
  const btn = field.parentElement.querySelector('[data-loop-toggle]');
  const css = getComputedStyle(document.documentElement);
  const tok = (n) => css.getPropertyValue(n).trim();
  const tint = [tok('--color-glyph-1'), tok('--color-glyph-2'), tok('--color-glyph-3'), tok('--color-glyph-4'), tok('--color-accent-deep')];
  const ink = tok('--color-ink');
  const mono = tok('--font-outlier');
  const CW = 8, CH = 16, ramp = '.:-=+*#%';
  const streams = [
    { name: 'mongosh', at: 0.28, to: -3, msg: '{insert:"orders",documents:[{sku:"A-12",qty:3}]}   ' },
    { name: 'node', at: 0.5, to: 0, msg: '{find:"orders",filter:{qty:{$gt:1}},limit:20}   ' },
    { name: 'pymongo', at: 0.72, to: 3, msg: '{update:"orders",updates:[{q:{sku:"A-12"},u:{$inc:{qty:1}}}]}   ' },
  ];
  const sinkName = field.dataset.sink || 'app.log';
  let cols = 0, rows = 0, dpr = 1;

  const hash = (x, y) => { const s = Math.sin(x * 127.1 + y * 311.7) * 43758.5453; return s - Math.floor(s); };
  const noise = (x, y) => {
    const xi = Math.floor(x), yi = Math.floor(y), xf = x - xi, yf = y - yi;
    const u = xf * xf * (3 - 2 * xf), v = yf * yf * (3 - 2 * yf);
    const a = hash(xi, yi), b = hash(xi + 1, yi), c = hash(xi, yi + 1), d = hash(xi + 1, yi + 1);
    return a + (b - a) * u + (c - a) * v + (a - b - c + d) * u * v;
  };

  const resize = () => {
    const r = canvas.getBoundingClientRect();
    dpr = Math.min(devicePixelRatio || 1, 2);
    canvas.width = Math.round(r.width * dpr);
    canvas.height = Math.round(r.height * dpr);
    cols = Math.floor(r.width / CW);
    rows = Math.floor(r.height / CH);
  };

  const draw = (t) => {
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, cols * CW, rows * CH);
    ctx.font = `13px ${mono}`;
    ctx.textBaseline = 'top';
    const sinkCol = Math.max(24, Math.floor(cols * 0.7));
    const sinkRow = Math.floor(rows * 0.5);
    const buckets = tint.map(() => []);
    const put = (c, r, ch, level) => { if (c >= 0 && c < cols && r >= 0 && r < rows) buckets[level].push(c, r, ch); };
    const pathRow = (s, c) => {
      const u = Math.min(1, Math.max(0, ((c - 9) / (sinkCol - 9) - 0.3) / 0.7));
      const e = u * u * (3 - 2 * u);
      return Math.round(rows * s.at + (sinkRow + s.to - rows * s.at) * e);
    };
    const taken = new Set();
    // the streams: the frames themselves, moving toward the file
    streams.forEach((s, si) => {
      const shift = Math.floor(t * 9) + si * 13;
      for (let c = 9; c < sinkCol; c++) {
        const r = pathRow(s, c);
        const ch = s.msg[(((c - shift) % s.msg.length) + s.msg.length) % s.msg.length];
        taken.add(c + r * cols);
        if (ch === ' ') continue;
        const head = ((c - shift) % s.msg.length + s.msg.length) % s.msg.length < 6;
        put(c, r, ch, head ? 4 : 3);
      }
    });
    // the raw side: noise thickening around each stream, thinning to nothing
    for (let r = 0; r < rows; r++) {
      for (let c = 0; c < sinkCol; c++) {
        if (taken.has(c + r * cols)) continue;
        let d = 99;
        for (const s of streams) d = Math.min(d, Math.abs(r - pathRow(s, c)));
        const n = noise(c * 0.13 - t * 0.9, r * 0.32 + t * 0.15);
        const v = n * Math.exp(-d / 2.4) * 1.2 + (hash(c, r) > 0.985 ? 0.32 : 0);
        if (v < 0.3) continue;
        const k = Math.min(ramp.length - 1, Math.floor((v - 0.3) * 11));
        put(c, r, ramp[k], v > 0.9 ? 2 : v > 0.55 ? 1 : 0);
      }
    }
    // the file: one column, and on its far side the resolved state
    for (let r = sinkRow - 5; r <= sinkRow + 5; r++) put(sinkCol, r, '|', 3);
    for (let r = 0; r < rows; r += 2) {
      for (let c = sinkCol + 3; c < cols; c += 2) put(c, r, '.', 0);
    }
    buckets.forEach((b, level) => {
      ctx.fillStyle = tint[level];
      for (let i = 0; i < b.length; i += 3) ctx.fillText(b[i + 2], b[i] * CW, b[i + 1] * CH);
    });
    // labels: the drivers on the left, the file at the sink
    ctx.font = `500 13px ${mono}`;
    ctx.fillStyle = ink;
    streams.forEach((s) => ctx.fillText(s.name, 0, pathRow(s, 0) * CH));
    ctx.fillText(sinkName, (sinkCol + 2) * CW, sinkRow * CH);
  };

  const reduce = matchMedia('(prefers-reduced-motion: reduce)');
  const st = { seen: false, held: reduce.matches, raf: 0, last: 0, t: 4 };
  const frame = (now) => {
    st.raf = requestAnimationFrame(frame);
    if (now - st.last < 33) return; // 30 fps
    st.t += st.last ? Math.min(now - st.last, 100) / 1000 : 0;
    st.last = now;
    draw(st.t);
  };
  const sync = () => {
    const run = st.seen && !st.held;
    if (run && !st.raf) { st.last = 0; st.raf = requestAnimationFrame(frame); }
    if (!run && st.raf) { cancelAnimationFrame(st.raf); st.raf = 0; }
    if (btn) btn.textContent = st.held ? btn.dataset.play : btn.dataset.pause;
  };
  resize();
  draw(st.t);
  new ResizeObserver(() => { resize(); draw(st.t); }).observe(field);
  new IntersectionObserver(([e]) => { st.seen = e.isIntersecting; sync(); }).observe(field);
  if (btn) btn.addEventListener('click', () => { st.held = !st.held; sync(); });
  reduce.addEventListener('change', () => { st.held = reduce.matches; sync(); });
}
