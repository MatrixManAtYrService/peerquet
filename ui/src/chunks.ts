// The map of a snapshot: every block of every file, grey until this
// browser holds it, then coloured by where it came from. Blocks a read
// touches are ringed for a moment. The snapshot is drawn part by part, as
// the app's model names its parts.

import { BLOCK, type Engine, type FileInfo, filesOf } from './engine.js';
import { h, size } from './dom.js';

const NONE = 0, HTTP = 1, PEER = 2, STORED = 3;
const HALO_MS = 2500;
const CELL = 7, MAX_ROWS = 24;
const LABELS = [['none', 'Not held'], ['http', 'Over HTTP'], ['peer', 'From peers'], ['stored', 'Kept from earlier']] as const;

interface Part {
  name: string;
  files: FileInfo[];
  /** The snapshot's block numbers that are this part's, in order. */
  pieces: Uint32Array;
  canvas: HTMLCanvasElement;
  count: HTMLElement;
  cols: number;
  per: number;
  halos: Map<number, number>;
}

export interface Chunks { element: HTMLElement; totals(): number[]; }

export function chunks(engine: Engine, partOf: (path: string) => string = path => path): Chunks {
  const files = filesOf(engine);
  const total = files.reduce((n, f) => n + f.blocks, 0);
  const source = new Uint8Array(total);
  const totals = [total, 0, 0, 0];
  const have = engine.have();
  for (let p = 0; p < total; p++) {
    if (have[p >> 3]! & (0x80 >> (p & 7))) { source[p] = STORED; totals[NONE]!--; totals[STORED]!++; }
  }

  const named = new Map<string, FileInfo[]>();
  for (const file of files) {
    const name = partOf(file.path);
    named.set(name, [...(named.get(name) ?? []), file]);
  }
  const legend = h('div', { class: 'legend' });
  const counts = LABELS.map(([key, label]) => {
    const n = h('b', {});
    legend.append(h('span', {}, h('i', { style: `background:var(--${key})` }), label, ' ', n));
    return n;
  });
  const element = h('div', { class: 'chunks' }, legend);
  // Which part a block is in, and where in it.
  const partOfPiece: Part[] = new Array(total);
  const placeOfPiece = new Uint32Array(total);
  const parts: Part[] = [...named].map(([name, held]) => {
    const pieces = new Uint32Array(held.reduce((n, f) => n + f.blocks, 0));
    let i = 0;
    for (const file of held) for (let b = 0; b < file.blocks; b++) pieces[i++] = file.first + b;
    const canvas = h('canvas', {});
    const count = h('span', { class: 'quiet' });
    const part: Part = { name, files: held, pieces, canvas, count, cols: 1, per: 1, halos: new Map() };
    pieces.forEach((piece, place) => { partOfPiece[piece] = part; placeOfPiece[piece] = place; });
    const bytes = held.reduce((n, f) => n + f.length, 0);
    element.append(h('div', { class: 'part' },
      h('div', { class: 'part-name' }, h('b', {}, name), h('span', { class: 'quiet' }, ` ${size(bytes)} · `), count),
      canvas));
    canvas.addEventListener('mousemove', e => {
      const cell = Math.floor(e.offsetY / CELL) * part.cols + Math.floor(e.offsetX / CELL);
      const piece = part.pieces[cell * part.per];
      if (piece === undefined) { canvas.title = ''; return; }
      const file = part.files.findLast(f => f.first <= piece)!;
      canvas.title = `${file.path}, block ${piece - file.first} of ${file.blocks}` +
        (part.per > 1 ? ` (one square is ${part.per} blocks)` : '');
    });
    return part;
  });

  const colours = () => {
    const style = getComputedStyle(element);
    return ['--none', '--http', '--peer', '--stored', '--ink', '--surface'].map(v => style.getPropertyValue(v).trim());
  };
  const rgb = (hex: string) => [1, 3, 5].map(i => parseInt(hex.slice(i, i + 2), 16));

  function layout(): void {
    const width = element.clientWidth;
    if (width <= 0) return;
    const cols = Math.max(1, Math.floor(width / CELL));
    const ratio = devicePixelRatio || 1;
    for (const part of parts) {
      part.per = Math.max(1, Math.ceil(part.pieces.length / (cols * MAX_ROWS)));
      const cells = Math.ceil(part.pieces.length / part.per);
      part.cols = Math.min(cols, cells);
      const rows = Math.ceil(cells / part.cols);
      part.canvas.style.width = part.cols * CELL + 'px';
      part.canvas.style.height = rows * CELL + 'px';
      part.canvas.width = part.cols * CELL * ratio;
      part.canvas.height = rows * CELL * ratio;
    }
    schedule();
  }

  let frame = 0;
  function draw(now: number): void {
    frame = 0;
    if (!element.isConnected || element.clientWidth <= 0) return;
    const [none, http, peer, stored, ink] = colours();
    if (!none) return;
    const paint = [none, http!, peer!, stored!].map(rgb);
    const ratio = devicePixelRatio || 1;
    let again = false;
    for (const part of parts) {
      const ctx = part.canvas.getContext('2d')!;
      ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
      ctx.clearRect(0, 0, part.canvas.width, part.canvas.height);
      const cells = Math.ceil(part.pieces.length / part.per);
      let held = 0;
      for (let c = 0; c < cells; c++) {
        // The commonest source's colour, as strong as the share that is held.
        const n = [0, 0, 0, 0];
        for (let i = c * part.per; i < Math.min((c + 1) * part.per, part.pieces.length); i++) n[source[part.pieces[i]!]!]!++;
        const all = n[0]! + n[1]! + n[2]! + n[3]!;
        held += all - n[0]!;
        let top = 1;
        if (n[2]! > n[top]!) top = 2;
        if (n[3]! > n[top]!) top = 3;
        const share = (all - n[0]!) / all;
        const mix = paint[0]!.map((g, i) => Math.round(g + (paint[top]![i]! - g) * share));
        ctx.fillStyle = `rgb(${mix})`;
        ctx.fillRect((c % part.cols) * CELL, Math.floor(c / part.cols) * CELL, CELL - 1, CELL - 1);
      }
      part.count.textContent = `${held.toLocaleString()} of ${part.pieces.length.toLocaleString()} blocks held`;
      // Blocks a read touched: a ring that fades.
      ctx.strokeStyle = ink!;
      ctx.lineWidth = 1.5;
      for (const [c, at] of part.halos) {
        const age = (now - at) / HALO_MS;
        if (age >= 1) { part.halos.delete(c); continue; }
        ctx.globalAlpha = 1 - age;
        ctx.strokeRect((c % part.cols) * CELL - 1, Math.floor(c / part.cols) * CELL - 1, CELL + 1, CELL + 1);
        again = true;
      }
      ctx.globalAlpha = 1;
    }
    counts.forEach((b, i) => { b.textContent = totals[i]!.toLocaleString(); });
    if (again) schedule();
  }
  const schedule = () => { frame ||= requestAnimationFrame(draw); };

  const byPath = new Map(files.map(f => [f.path, f]));
  engine.onRead((path, start, end) => {
    const file = byPath.get(path);
    if (!file) return;
    const now = performance.now();
    for (let block = Math.floor(start / BLOCK); block <= Math.floor((end - 1) / BLOCK); block++) {
      const piece = file.first + block;
      const part = partOfPiece[piece];
      if (part) part.halos.set(Math.floor(placeOfPiece[piece]! / part.per), now);
    }
    schedule();
  });
  engine.onBlock((path, block, from) => {
    const file = byPath.get(path);
    if (!file) return;
    const piece = file.first + block;
    // One read back from storage keeps the colour it was given at the start.
    if (source[piece] === NONE) {
      const kind = from === -1 ? HTTP : from === -2 ? STORED : PEER;
      source[piece] = kind;
      totals[NONE]!--; totals[kind]!++;
    }
    schedule();
  });

  new ResizeObserver(layout).observe(element);
  matchMedia('(prefers-color-scheme: dark)').addEventListener('change', schedule);
  return { element, totals: () => [...totals] };
}
