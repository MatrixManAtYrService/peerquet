// One page's place in the swarm. A session opens the snapshot the params
// point at, and any others the app opens beside it, and holds the one
// switch that says whether this tab talks to peers.
//
// Every session starts with peers off unless told otherwise: talking to
// peers shows them this browser's IP address and spends its upload, so it
// is the reader's to turn on.

import { type Engine, type EngineOptions, type Stats, type Wasm, statsOf } from './engine.js';
import type { Params, Pointer } from './params.js';

/** `off`: HTTP and the cache only. `on`: peers too. `only`: peers and the cache, no HTTP. */
export type Peers = 'off' | 'on' | 'only';

export interface SessionOptions<E extends Engine> {
  wasm: Wasm<E>;
  /** The pointer, as the params had it. */
  pointer: Params;
  peers?: Peers;
  /** The name of the browser's store of blocks, or false to keep them in memory only. */
  cache?: string | false;
  /** What relative addresses in a pointer are relative to. Default: this page. */
  base?: string;
}

/** A pointer, checked and in full. */
export type Checked = Required<Pick<Pointer, 'id' | 'seq' | 'trackers' | 'bases' | 'stun'>> & { name: string | null; signed: boolean };

/** Nothing serves the snapshot over HTTP and this browser has no copy: only peers have it, and they are off. */
export class NeedsPeers extends Error {
  constructor() { super('only peers have this, and peers are off'); }
}

/** An engine the session holds, with what the page calls it. */
export interface Held<E extends Engine> { label: string; engine: E; pointer: Checked | null }

export class Session<E extends Engine = Engine> {
  readonly held: Held<E>[] = [];
  private listeners: ((sharing: boolean) => void)[] = [];
  private constructor(
    private readonly wasm: Wasm<E>,
    readonly pointer: Checked,
    readonly engine: E,
    private on: boolean,
    private readonly http: boolean,
    private readonly cache: string | false,
    private readonly base: string,
  ) {
    this.held.push({ label: pointer.name ?? 'snapshot', engine, pointer });
    // Closing the tab without turning peers off: say goodbye all the same,
    // so that nobody is left waiting on this tab.
    addEventListener('pagehide', () => { if (this.on) this.share(false); });
  }

  /** Opens the snapshot a pointer names. Throws {@link NeedsPeers}, or an Error that says what is wrong. */
  static async open<E extends Engine>(options: SessionOptions<E>): Promise<Session<E>> {
    const peers = options.peers ?? 'off';
    const base = options.base ?? location.href;
    const cache = options.cache ?? 'peerquet';
    const pointer = check(options.wasm, options.pointer);
    const on = peers !== 'off', http = peers !== 'only';
    const engine = await opened(options.wasm.Engine.open(engineOptions(pointer, { on, http, cache, base })));
    return new Session(options.wasm, pointer, engine, on, http, cache, base);
  }

  /** Whether this tab is in the swarm. */
  get sharing(): boolean { return this.on; }

  /** Joins or leaves the swarm, for every snapshot the session holds. */
  share(on: boolean): void {
    this.on = on;
    for (const { engine } of this.held) { if (on) engine.connect(); else engine.disconnect(); }
    for (const listener of this.listeners) listener(on);
  }

  onShare(listener: (sharing: boolean) => void): void { this.listeners.push(listener); }

  /** Opens another snapshot beside the first, under the same switch. */
  async also(label: string, pointer: Params): Promise<E> {
    const checked = check(this.wasm, pointer);
    const engine = await opened(this.wasm.Engine.open(engineOptions(checked, { on: this.on, http: this.http, cache: this.cache, base: this.base })));
    this.held.push({ label, engine, pointer: checked });
    return engine;
  }

  /** Makes a snapshot of files this page has in memory and serves it from this tab. */
  async publish(label: string, files: [string, Uint8Array][]): Promise<E> {
    const { trackers, iceServers, cache } = engineOptions(this.pointer, { on: this.on, http: this.http, cache: this.cache, base: this.base });
    const engine = await this.wasm.Engine.publish({ name: label, trackers, iceServers, cache, peers: this.on }, files);
    this.held.push({ label, engine, pointer: null });
    return engine;
  }

  stats(): Stats { return statsOf(this.engine); }
}

function check<E extends Engine>(wasm: Wasm<E>, pointer: Params): Checked {
  return JSON.parse(wasm.readPointer(JSON.stringify(pointer))) as Checked;
}

function engineOptions(pointer: Checked, to: { on: boolean; http: boolean; cache: string | false; base: string }): EngineOptions {
  const absolute = (address: string) => new URL(address, to.base).href;
  return {
    id: pointer.id,
    iceServers: pointer.stun.length ? [{ urls: pointer.stun }] : [],
    cache: to.cache,
    // A tracker's address may be relative to the page too; it is ws(s).
    trackers: pointer.trackers.map(t => absolute(t).replace(/^http/, 'ws')),
    // Whether to join the swarm now. connect() joins it later.
    peers: to.on,
    ...(to.http ? { bases: pointer.bases.map(absolute) } : {}),
  };
}

async function opened<E>(opening: Promise<E>): Promise<E> {
  try { return await opening; }
  catch (e) {
    if (/peers are off/.test((e as Error).message)) throw new NeedsPeers();
    throw e;
  }
}
