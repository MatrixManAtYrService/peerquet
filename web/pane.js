// A thin pane at the edge of the page that maps the whole snapshot: every
// block of every file, grey until this browser holds it, then coloured by
// where it came from. Blocks a query reads glow for a moment, and files with
// blocks on their way get a small progress bar.
//
//   import { attachPane } from './pane.js';
//   const pane = attachPane(engine);          // adds itself to document.body
//   pane.detach();
//
// Options: `parent` (default document.body), `open` (default true), and
// `theme`: 'light' or 'dark' to match the page, or 'auto' (the default) to
// follow the system.
//
// It needs only the engine's files(), have(), onRead() and onBlock().

const BLOCK = 16384;
const NONE = 0, HTTP = 1, PEER = 2, STORED = 3;
const HALO_MS = 2500;

// Categorical slots 1-3 of the palette, in fixed order, with their dark-mode
// steps; checked for colour-blind separation in both modes.
const CSS = `
:host { all: initial; position: fixed; top: 0; right: 0; bottom: 0; z-index: 2147483000;
  --surface: #ffffff; --ink: #191919; --ink-2: #666666; --line: #e7e7e7; --none: #d9d9d9;
  --http: #257de0; --peer: #f47230; --stored: #00b894;
  font: 12px/1.35 system-ui, sans-serif; color: var(--ink); }
@media (prefers-color-scheme: dark) { :host(:not(.light)) {
  --surface: #191919; --ink: #efefef; --ink-2: #9c9c9c; --line: #303030; --none: #3a3a3a;
  --http: #338ced; --peer: #e76624; --stored: #00a888; } }
:host(.dark) {
  --surface: #191919; --ink: #efefef; --ink-2: #9c9c9c; --line: #303030; --none: #3a3a3a;
  --http: #338ced; --peer: #e76624; --stored: #00a888; }
.pane { height: 100%; box-sizing: border-box; background: var(--surface); border-left: 1px solid var(--line);
  display: flex; flex-direction: column; width: 232px; }
.pane.shut { width: 22px; cursor: pointer; }
.head { display: flex; align-items: center; justify-content: space-between; padding: 8px 10px 4px; font-weight: 600; }
button { all: unset; cursor: pointer; color: var(--ink-2); padding: 0 4px; font-size: 14px; }
button:focus-visible { outline: 2px solid var(--http); }
.sub { padding: 0 10px 6px; color: var(--ink-2); }
.legend { padding: 0 10px 8px; display: grid; grid-template-columns: 10px 1fr auto; gap: 2px 6px; align-items: center; }
.legend i { width: 10px; height: 10px; border-radius: 2px; }
.legend span:last-child, .legend b { font-variant-numeric: tabular-nums; font-weight: 400; color: var(--ink-2); }
.map { flex: 1; min-height: 0; padding: 0 10px; position: relative; }
.shut .map { padding: 0 4px; }
canvas { display: block; }
.fetching { padding: 6px 10px 10px; max-height: 30%; overflow: auto; }
.fetching:empty { display: none; }
.row { margin-top: 5px; }
.row div:first-child { white-space: nowrap; overflow: hidden; text-overflow: ellipsis; direction: rtl; text-align: left; color: var(--ink-2); }
.bar { height: 3px; border-radius: 2px; background: var(--none); margin-top: 2px; overflow: hidden; }
.bar i { display: block; height: 100%; background: var(--ink); border-radius: 2px; transition: width .15s; }
.tip { position: absolute; right: 100%; margin-right: 8px; background: var(--surface); border: 1px solid var(--line);
  border-radius: 4px; padding: 5px 8px; white-space: nowrap; pointer-events: none; box-shadow: 0 2px 8px #0003; }
.tip b { display: block; font-weight: 600; }
.shut .head span, .shut .sub, .shut .legend, .shut .fetching { display: none; }
.shut .head { padding: 8px 0 4px; justify-content: center; }
`;

export function attachPane(engine, { parent = document.body, open = true, theme = 'auto' } = {}) {
  const files = JSON.parse(engine.files()).map(([path, length, first]) =>
    ({ path, length, first, blocks: Math.ceil(length / BLOCK) }));
  const byPath = new Map(files.map(f => [f.path, f]));
  const pieces = files.reduce((n, f) => n + f.blocks, 0);
  const bytes = files.reduce((n, f) => n + f.length, 0);

  // Where each block came from, and how many came from each.
  const source = new Uint8Array(pieces);
  const totals = [pieces, 0, 0, 0];
  const have = engine.have();
  for (let p = 0; p < pieces; p++) {
    if (have[p >> 3] & (0x80 >> (p & 7))) { source[p] = STORED; totals[NONE]--; totals[STORED]++; }
  }

  const host = document.createElement('div');
  if (theme !== 'auto') host.className = theme;
  const root = host.attachShadow({ mode: 'open' });
  root.innerHTML = `<style>${CSS}</style>
    <div class="pane" role="complementary" aria-label="What this browser holds of the index">
      <div class="head"><span>Index</span><button title="Collapse or expand" aria-label="Collapse or expand the index pane">›</button></div>
      <div class="sub"></div>
      <div class="legend"></div>
      <div class="map"><canvas></canvas><div class="tip" hidden></div></div>
      <div class="fetching" aria-live="polite"></div>
    </div>`;
  const $ = s => root.querySelector(s);
  const pane = $('.pane'), canvas = $('canvas'), tip = $('.tip'), ctx = canvas.getContext('2d');
  const size = n => n >= 2 ** 30 ? (n / 2 ** 30).toFixed(1) + ' GB' : n >= 2 ** 20 ? (n / 2 ** 20).toFixed(1) + ' MB' : Math.ceil(n / 1024) + ' KB';
  $('.sub').textContent = `${files.length.toLocaleString()} file${files.length === 1 ? '' : 's'}, ${size(bytes)}`;
  const LABELS = [['none', 'Not held'], ['http', 'Fetched over HTTP'], ['peer', 'Fetched from peers'], ['stored', 'Kept from earlier']];
  $('.legend').innerHTML = LABELS.map(([key, label], i) =>
    `<i style="background:var(--${key})"></i><span>${label}</span><b data-n="${i}"></b>`).join('');
  const counts = [...root.querySelectorAll('.legend b')];

  // The map: a grid of cells, each standing for `per` consecutive blocks.
  let cols = 1, rows = 1, cell = 4, per = 1, held = new Uint32Array(4);
  const colours = () => {
    const style = getComputedStyle(host);
    return ['--none', '--http', '--peer', '--stored', '--ink', '--surface'].map(v => style.getPropertyValue(v).trim());
  };
  const rgb = hex => [1, 3, 5].map(i => parseInt(hex.slice(i, i + 2), 16));

  function layout() {
    const box = $('.map');
    const shut = pane.classList.contains('shut');
    const width = box.clientWidth - (shut ? 8 : 20), height = box.clientHeight - 4;
    if (width <= 0 || height <= 0) return;
    cell = shut ? width : Math.max(2, Math.min(10, Math.floor(Math.sqrt(width * height / Math.max(pieces, 1)))));
    cols = shut ? 1 : Math.max(1, Math.floor(width / cell));
    const rowHeight = shut ? 2 : cell;
    rows = Math.max(1, Math.floor(height / rowHeight));
    per = Math.max(1, Math.ceil(pieces / (cols * rows)));
    rows = Math.ceil(pieces / per / cols);
    const ratio = devicePixelRatio || 1;
    canvas.style.width = cols * cell + 'px';
    canvas.style.height = rows * rowHeight + 'px';
    canvas.width = cols * cell * ratio;
    canvas.height = rows * rowHeight * ratio;
    ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
    // How many of each cell's blocks came from each source.
    held = new Uint32Array(Math.ceil(pieces / per) * 4);
    for (let p = 0; p < pieces; p++) held[Math.floor(p / per) * 4 + source[p]]++;
    dirty = true;
  }

  const halos = new Map();      // cell -> when it was last read
  const waiting = new Map();    // file -> { want: Set of blocks, asked, done-at }
  let dirty = true, frame = 0, detached = false;

  function draw(now) {
    frame = 0;
    if (detached) return;
    const shut = pane.classList.contains('shut');
    const rowHeight = shut ? 2 : cell, gap = !shut && cell >= 4 ? 1 : 0;
    const [none, http, peer, stored, ink, surface] = colours();
    const paint = [none, http, peer, stored].map(rgb);
    ctx.fillStyle = surface;
    ctx.fillRect(0, 0, cols * cell, rows * rowHeight);
    const cells = held.length / 4;
    for (let c = 0; c < cells; c++) {
      const n = held.subarray(c * 4, c * 4 + 4);
      const total = n[0] + n[1] + n[2] + n[3];
      // The commonest source's colour, as strong as the share that is held.
      let top = 1;
      if (n[2] > n[top]) top = 2;
      if (n[3] > n[top]) top = 3;
      const share = (total - n[0]) / total;
      const mix = paint[0].map((g, i) => Math.round(g + (paint[top][i] - g) * share));
      ctx.fillStyle = `rgb(${mix})`;
      ctx.fillRect((c % cols) * cell, Math.floor(c / cols) * rowHeight, cell - gap, rowHeight - gap);
    }
    // Blocks on their way: a dot in the cell.
    ctx.fillStyle = ink;
    for (const [file, state] of waiting) {
      const seen = new Set();
      for (const block of state.want) {
        const c = Math.floor((file.first + block) / per);
        if (seen.has(c)) continue;
        seen.add(c);
        const d = Math.max(1, Math.floor((cell - gap) / 3));
        ctx.fillRect((c % cols) * cell + (cell - gap - d) / 2, Math.floor(c / cols) * rowHeight + (rowHeight - gap - d) / 2, d, d);
      }
    }
    // Blocks a query read: a ring that fades.
    ctx.strokeStyle = ink;
    ctx.lineWidth = shut ? 1 : 1.5;
    for (const [c, at] of halos) {
      const age = (now - at) / HALO_MS;
      if (age >= 1) { halos.delete(c); continue; }
      ctx.globalAlpha = 1 - age;
      const grow = shut ? 0 : 1 + 2 * age;
      ctx.strokeRect((c % cols) * cell - grow, Math.floor(c / cols) * rowHeight - grow, cell - gap + 2 * grow, rowHeight - gap + 2 * grow);
    }
    ctx.globalAlpha = 1;
    counts.forEach((b, i) => { b.textContent = totals[i].toLocaleString(); });
    dirty = false;
    if (halos.size) schedule();
  }
  const schedule = () => { frame ||= requestAnimationFrame(draw); };

  function listFetches() {
    const box = $('.fetching');
    const now = performance.now();
    for (const [file, state] of waiting) {
      if (!state.want.size && now - state.done > 1200) { state.row.remove(); waiting.delete(file); continue; }
      if (!state.row) {
        state.row = document.createElement('div');
        state.row.className = 'row';
        state.row.innerHTML = '<div></div><div class="bar"><i></i></div>';
        state.row.firstChild.textContent = file.path;
        state.row.title = file.path;
        box.append(state.row);
      }
      const done = state.asked - state.want.size;
      state.row.querySelector('i').style.width = 100 * done / state.asked + '%';
      state.row.lastChild.title = `${done} of ${state.asked} blocks`;
    }
  }
  const timer = setInterval(listFetches, 200);

  engine.onRead((path, start, end) => {
    const file = byPath.get(path);
    if (!file || detached) return;
    const now = performance.now();
    for (let block = Math.floor(start / BLOCK); block <= Math.floor((end - 1) / BLOCK); block++) {
      const piece = file.first + block;
      halos.set(Math.floor(piece / per), now);
      if (source[piece] !== NONE) continue;
      let state = waiting.get(file);
      if (!state || (!state.want.size && state.done)) {
        state = { want: new Set(), asked: 0, done: 0, row: state?.row };
        waiting.set(file, state);
      }
      if (!state.want.has(block)) { state.want.add(block); state.asked++; }
    }
    listFetches();
    schedule();
  });

  engine.onBlock((path, block, from) => {
    const file = byPath.get(path);
    if (!file || detached) return;
    const piece = file.first + block;
    const state = waiting.get(file);
    if (state?.want.delete(block) && !state.want.size) state.done = performance.now();
    // One read back from storage keeps the colour it was given at the start.
    const kind = from === -1 ? HTTP : from === -2 ? STORED : PEER;
    if (source[piece] === NONE) {
      const c = Math.floor(piece / per) * 4;
      held[c + NONE]--; held[c + kind]++;
      totals[NONE]--; totals[kind]++;
      source[piece] = kind;
    }
    schedule();
  });

  // What the pointer is over: the file, and how much of it is held.
  canvas.addEventListener('mousemove', e => {
    const shut = pane.classList.contains('shut');
    const c = Math.floor(e.offsetY / (shut ? 2 : cell)) * cols + Math.floor(e.offsetX / cell);
    const piece = c * per;
    if (piece >= pieces || piece < 0) { tip.hidden = true; return; }
    // The last file that starts at or before this block.
    let lo = 0, hi = files.length - 1;
    while (lo < hi) {
      const mid = lo + hi + 1 >> 1;
      if (files[mid].first <= piece) lo = mid; else hi = mid - 1;
    }
    const file = files[lo];
    let got = 0;
    for (let p = file.first; p < file.first + file.blocks; p++) if (source[p]) got++;
    tip.replaceChildren(Object.assign(document.createElement('b'), { textContent: file.path }),
      `${size(file.length)}, ${got.toLocaleString()} of ${file.blocks.toLocaleString()} blocks held` +
      (per > 1 ? ` · one cell is ${per.toLocaleString()} blocks` : ` · block ${piece - file.first}`));
    tip.style.top = Math.max(0, e.offsetY - 10) + 'px';
    tip.hidden = false;
  });
  canvas.addEventListener('mouseleave', () => { tip.hidden = true; });

  function toggle(to) {
    pane.classList.toggle('shut', to);
    $('button').textContent = pane.classList.contains('shut') ? '‹' : '›';
    layout();
    schedule();
  }
  $('button').addEventListener('click', e => { e.stopPropagation(); toggle(); });
  pane.addEventListener('click', () => { if (pane.classList.contains('shut')) toggle(false); });
  const resized = new ResizeObserver(() => { layout(); schedule(); });
  const scheme = matchMedia('(prefers-color-scheme: dark)');
  scheme.addEventListener('change', schedule);

  parent.append(host);
  resized.observe($('.map'));
  toggle(!open);

  return {
    element: host,
    toggle,
    // Counts by source, for a table or a test: [notHeld, http, peers, stored].
    totals: () => [...totals],
    detach() {
      detached = true;
      clearInterval(timer);
      resized.disconnect();
      scheme.removeEventListener('change', schedule);
      host.remove();
    },
  };
}
