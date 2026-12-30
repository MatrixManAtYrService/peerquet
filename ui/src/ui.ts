// <peerquet-ui>: what every page over peerquet shows of the swarm, in four
// parts.
//
//   params  the JSON that says what to open, the link to it, and the switch
//           that turns peers on
//   peers   the trackers and peers of each snapshot the page has open
//   chunks  which blocks of the snapshot this browser holds, and from where
//   debug   the engine's counts and a log of what it read
//
//   <peerquet-ui layout="tabs"></peerquet-ui>
//
// `layout="tabs"` (the default) is a strip across the top that opens one
// part at a time; `layout="panes"` lays all four open, to show the idea.
//
// The page calls start() once. It reads the link, opens the snapshot, and
// resolves with the session; or shows why it could not and resolves with
// null, leaving the reader at the params part to paste something else or
// turn peers on.

import { chunks, type Chunks } from './chunks.js';
import { count, h, size } from './dom.js';
import { BLOCK, type Engine, type Wasm, statsOf } from './engine.js';
import type { Model } from './model.js';
import { type Params, pasted, readLink, writeLink } from './params.js';
import { NeedsPeers, type Peers, Session } from './session.js';

export interface StartOptions<E extends Engine> {
  wasm: Wasm<E>;
  /** The link's key: `#<key>=…`. Default `params`. */
  key?: string;
  /** The name of the browser's store of blocks. `?cache=off` in the address keeps them in memory only. */
  cache?: string;
  model?: Model;
  /** The pointer within the params, when the app has added keys of its own. Default: all of them. */
  pointerOf?: (params: Params) => Params;
  /** What the thing being opened is called, in what the reader is told. Default `snapshot`. */
  noun?: string;
}

export interface Started<E extends Engine> {
  session: Session<E>;
  params: Params;
  /** The fragment's other keys: the app's own. */
  rest: Record<string, string>;
}

const PARTS = ['params', 'peers', 'chunks', 'debug'] as const;
type PartName = typeof PARTS[number];

// The palette of the chunks map: categorical slots in fixed order, with
// their dark-mode steps, checked for colour-blind separation in both modes.
const CSS = `
:host { display: block; --surface: #ffffff; --raised: #f6f6f6; --ink: #191919; --ink-2: #666666; --line: #e2e2e2;
  --accent: #1f6fcb; --accent-ink: #ffffff; --bad: #b3261e;
  --none: #d9d9d9; --http: #257de0; --peer: #f47230; --stored: #00b894;
  font: 13px/1.45 system-ui, sans-serif; color: var(--ink); }
@media (prefers-color-scheme: dark) { :host {
  --surface: #191919; --raised: #232323; --ink: #efefef; --ink-2: #a0a0a0; --line: #353535;
  --accent: #5aa5f2; --accent-ink: #10202f; --bad: #f2867f;
  --none: #3a3a3a; --http: #338ced; --peer: #e76624; --stored: #00a888; } }
* { box-sizing: border-box; }
[hidden] { display: none !important; }
.quiet { color: var(--ink-2); }
.bad { color: var(--bad); }
nav { display: flex; gap: .25rem; align-items: center; flex-wrap: wrap; border-bottom: 1px solid var(--line); padding: .35rem .75rem 0; }
nav button { all: unset; cursor: pointer; padding: .3rem .7rem; border: 1px solid transparent; border-bottom: 0;
  border-radius: 6px 6px 0 0; color: var(--ink-2); margin-bottom: -1px; }
nav button[aria-selected="true"] { color: var(--ink); border-color: var(--line); background: var(--raised); }
nav button:focus-visible, button:focus-visible, textarea:focus-visible { outline: 2px solid var(--accent); outline-offset: 1px; }
nav .summary { margin-left: auto; padding: .3rem 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
section { padding: .75rem; background: var(--raised); border-bottom: 1px solid var(--line); }
section h2 { font-size: .8rem; text-transform: uppercase; letter-spacing: .04em; color: var(--ink-2); margin: 0 0 .5rem; }
:host([layout="panes"]) nav button { display: none; }
:host([layout="panes"]) .parts { display: grid; grid-template-columns: repeat(auto-fit, minmax(17rem, 1fr)); }
:host([layout="panes"]) section { border-right: 1px solid var(--line); }
:host(:not([layout="panes"])) section h2 { display: none; }
textarea { width: 100%; height: 8rem; padding: .5rem; background: var(--surface); color: inherit; border: 1px solid var(--line);
  border-radius: 6px; font: 12px/1.4 ui-monospace, SFMono-Regular, Menlo, monospace; resize: vertical; }
.row { display: flex; gap: .5rem; align-items: center; flex-wrap: wrap; margin: .5rem 0; }
button { font: inherit; color: inherit; background: var(--surface); border: 1px solid var(--line); border-radius: 6px;
  padding: .25rem .65rem; cursor: pointer; }
button:hover { border-color: var(--ink-2); }
button.main { background: var(--accent); border-color: var(--accent); color: var(--accent-ink); }
label.switch { display: flex; gap: .5rem; align-items: baseline; cursor: pointer; margin-top: .5rem; }
label.switch input { accent-color: var(--accent); flex: none; }
p { margin: .3rem 0; }
dl { display: grid; grid-template-columns: max-content 1fr; gap: .1rem .75rem; margin: 0 0 .75rem; }
dt { color: var(--ink-2); }
dd { margin: 0; overflow-wrap: anywhere; font-variant-numeric: tabular-nums; }
h3 { font-size: .95rem; margin: 0 0 .25rem; }
.legend { display: flex; gap: .25rem 1rem; flex-wrap: wrap; margin-bottom: .5rem; color: var(--ink-2); }
.legend i { display: inline-block; width: 10px; height: 10px; border-radius: 2px; margin-right: .35rem; }
.legend b { font-weight: 400; font-variant-numeric: tabular-nums; }
.part { margin-top: .6rem; }
.part-name { overflow-wrap: anywhere; margin-bottom: .2rem; }
canvas { display: block; }
pre { margin: 0; font: 11.5px/1.45 ui-monospace, SFMono-Regular, Menlo, monospace; white-space: pre-wrap; overflow-wrap: anywhere;
  max-height: 16rem; overflow: auto; }
`;

export class PeerquetUi extends HTMLElement {
  private root = this.attachShadow({ mode: 'open' });
  private sections = {} as Record<PartName, HTMLElement>;
  private tabs = {} as Record<PartName, HTMLButtonElement>;
  private summary = h('span', { class: 'summary quiet' });
  private text = h('textarea', { spellcheck: 'false', 'aria-label': 'Params: JSON, or a link' });
  private problem = h('p', { class: 'bad', role: 'alert' });
  private note = h('p', { class: 'quiet' });
  private lines: string[] = [];
  private key = 'params';
  private rest: Record<string, string> = {};
  private params: Params | null = null;
  private session: Session | null = null;
  private map: Chunks | null = null;

  constructor() {
    super();
    const nav = h('nav', { role: 'tablist' });
    const parts = h('div', { class: 'parts' });
    for (const name of PARTS) {
      const tab = h('button', { role: 'tab', 'aria-selected': 'false' }, name);
      tab.onclick = () => this.show(this.shown === name ? null : name);
      const section = h('section', { role: 'tabpanel', 'aria-label': name }, h('h2', {}, name));
      this.tabs[name] = tab;
      this.sections[name] = section;
      nav.append(tab);
      parts.append(section);
    }
    nav.append(this.summary);
    this.root.append(h('style', {}, CSS), nav, parts);
    this.show(null);
  }

  private shown: PartName | null = null;
  /** Opens one part (in the tabs layout, shuts the others), or shuts them all. */
  show(name: PartName | null): void {
    this.shown = name;
    const panes = this.getAttribute('layout') === 'panes';
    for (const part of PARTS) {
      this.tabs[part].setAttribute('aria-selected', String(part === name));
      this.sections[part].hidden = !panes && part !== name;
    }
  }

  /** Adds a line to the debug part's log. */
  log(line: string): void {
    this.lines.push(`${new Date().toISOString().slice(11, 23)}  ${line}`);
    if (this.lines.length > 300) this.lines.shift();
  }

  /**
   * Reads the link and opens what it names. Null when there is nothing
   * open yet: the params part is showing, and says why.
   */
  async start<E extends Engine>(options: StartOptions<E>): Promise<Started<E> | null> {
    this.key = options.key ?? 'params';
    const noun = options.noun ?? 'snapshot';
    const query = new URLSearchParams(location.search);
    const link = readLink(this.key, location.hash, location.search);
    this.rest = link.rest;
    this.params = link.params;
    this.paramsPart(null, noun);
    if (!link.params) {
      const named = location.hash.length > 1 || query.has(this.key);
      this.ask(named ? `This link has no ${noun} in it that can be read.` : '');
      return null;
    }
    const peers: Peers = query.get('peers') === 'only' ? 'only' : query.get('peers') === 'on' ? 'on' : 'off';
    this.summary.textContent = `Opening the ${noun}…`;
    let session: Session<E>;
    try {
      session = await Session.open({
        wasm: options.wasm,
        pointer: (options.pointerOf ?? (p => p))(link.params),
        peers,
        cache: query.get('cache') === 'off' ? false : options.cache ?? 'peerquet',
      });
    } catch (e) {
      if (e instanceof NeedsPeers) {
        // Whether to go to peers for it is the reader's to decide.
        const on = h('button', { class: 'main' }, 'Turn peers on and open it');
        on.onclick = () => { query.set('peers', 'on'); location.search = `?${query}`; };
        this.ask('');
        this.note.replaceChildren(`This ${noun} can only be had from other readers. They will see your IP address, and you will serve them what you read. `, on);
      } else {
        this.ask(`This ${noun} can't be opened: ${(e as Error).message}`);
      }
      this.log(`open failed: ${(e as Error).message}`);
      return null;
    }
    this.session = session as unknown as Session;
    this.paramsPart(this.session, noun);
    this.map = chunks(session.engine, options.model?.part);
    this.sections.chunks.append(this.map.element);
    session.engine.onRead((path, start, end) => this.log(`read ${path} ${start}-${end}`));
    this.log(`opened ${session.pointer.id}`);
    // Out of the query string, if that is where the link had it.
    this.update(link.params, link.rest);
    const tick = () => this.tick(noun);
    tick();
    setInterval(tick, 1000);
    // A different link pasted into this tab.
    addEventListener('hashchange', () => {
      const now = readLink(this.key, location.hash, location.search);
      if (JSON.stringify(now.params) !== JSON.stringify(this.params)) location.reload();
    });
    return { session, params: link.params, rest: link.rest };
  }

  /** The app's word on what the link should now say: the params, and its own keys beside them. */
  update(params: Params, rest: Record<string, string> = this.rest): void {
    this.params = params;
    this.rest = rest;
    const query = new URLSearchParams(location.search);
    query.delete(this.key);
    history.replaceState(null, '', `${location.pathname}${query.size ? `?${query}` : ''}${writeLink(this.key, params, rest)}`);
    if (this.root.activeElement !== this.text) this.text.value = JSON.stringify(params, null, 2);
  }

  private ask(problem: string): void {
    this.problem.textContent = problem;
    this.summary.textContent = '';
    this.show('params');
  }

  private paramsPart(session: Session | null, noun: string): void {
    const open = h('button', { class: 'main' }, 'Open');
    open.onclick = () => {
      const link = pasted(this.key, this.text.value);
      if (!link?.params) { this.problem.textContent = `That is neither a ${noun}'s JSON nor a link to one.`; return; }
      const query = new URLSearchParams(location.search);
      query.delete(this.key);
      const search = query.size ? `?${query}` : '';
      const moving = search !== location.search;
      location.href = `${location.pathname}${search}${writeLink(this.key, link.params, link.rest)}`;
      // A change to the fragment alone doesn't load the page again.
      if (!moving) location.reload();
    };
    const copy = (button: HTMLButtonElement, label: string, text: () => string) => {
      button.onclick = async () => {
        try { await navigator.clipboard.writeText(text()); button.textContent = 'Copied'; }
        catch { button.textContent = "Couldn't copy"; }
        setTimeout(() => { button.textContent = label; }, 2000);
      };
      return button;
    };
    const clear = h('button', { title: `Close this ${noun}, to paste another` }, 'Clear');
    clear.onclick = () => {
      const query = new URLSearchParams(location.search);
      query.delete(this.key);
      location.href = `${location.pathname}${query.size ? `?${query}` : ''}#`;
      location.reload();
    };
    const row = h('div', { class: 'row' }, open);
    if (this.params) {
      row.append(
        copy(h('button', { title: `Copy a link to this ${noun}` }, 'Copy link'), 'Copy link', () => location.href),
        copy(h('button', { title: `Copy this ${noun}'s JSON: pasted into this page, it opens the same thing` }, 'Copy JSON'), 'Copy JSON',
          () => JSON.stringify(this.params, null, 2)),
        clear);
    }
    const children: Node[] = [
      h('h2', {}, 'params'),
      h('p', { class: 'quiet' }, `Paste a link to a ${noun}, or its JSON. Nothing you paste leaves this browser.`),
      this.text, row, this.problem, this.note,
    ];
    if (session) {
      const box = h('input', { type: 'checkbox', role: 'switch' });
      const told = h('span', {});
      const say = (on: boolean) => {
        box.checked = on;
        told.textContent = on
          ? 'Peers are on: this tab reads from other readers and serves them what it holds. Turn this off before closing the tab, so that nobody is left waiting on you.'
          : 'Peers are off: this tab reads over HTTP and serves nobody. Turning them on lets you read from other readers and serve them; they will see your IP address.';
      };
      box.onchange = () => session.share(box.checked);
      session.onShare(say);
      say(session.sharing);
      children.push(h('label', { class: 'switch quiet' }, box, told));
    }
    this.sections.params.replaceChildren(...children);
  }

  private tick(noun: string): void {
    const session = this.session;
    if (!session) return;
    const stats = session.stats();
    this.summary.textContent = [
      session.pointer.name ?? noun,
      `holding ${size(stats.held * BLOCK)} of ${size(stats.blocks * BLOCK)}`,
      stats.link ? count(stats.peers, 'peer') : 'peers off',
    ].join(' · ');
    const panes = this.getAttribute('layout') === 'panes';
    if (panes || this.shown === 'peers') {
      this.sections.peers.replaceChildren(h('h2', {}, 'peers'), ...session.held.map(({ label, engine, pointer }) => {
        const s = statsOf(engine);
        const facts: [string, string][] = [
          ['snapshot', `${engine.id().slice(0, 16)}…`],
          ['swarm', s.link
            ? `${count(s.link.open, 'peer')} connected, ${count(Math.max(0, s.link.connecting - s.link.open), 'offer')} out and unanswered`
            : 'not in it: peers are off'],
          ['trackers', pointer
            ? (pointer.trackers.length ? `${s.link ? `${s.link.trackers} of ${pointer.trackers.length} answering: ` : ''}${pointer.trackers.join(', ')}` : 'none named')
            : 'the same as the first'],
          ...(pointer ? [['STUN', pointer.stun.length ? pointer.stun.join(', ') : 'none: only peers on this network, or with public addresses, can connect'] as [string, string]] : []),
          ['blocks', `${s.fromPeers.toLocaleString()} from peers, ${s.served.toLocaleString()} served to them`],
        ];
        return h('div', {}, h('h3', {}, label), h('dl', {}, ...facts.flatMap(([k, v]) => [h('dt', {}, k), h('dd', {}, v)])));
      }));
    }
    if (panes || this.shown === 'debug') {
      this.sections.debug.replaceChildren(h('h2', {}, 'debug'),
        h('pre', {}, JSON.stringify(stats, null, 1) + '\n\n' + this.lines.slice(-80).reverse().join('\n')));
    }
  }
}

if (!customElements.get('peerquet-ui')) customElements.define('peerquet-ui', PeerquetUi);

declare global {
  interface HTMLElementTagNameMap { 'peerquet-ui': PeerquetUi }
}
