// peerquet's engine, as this library uses it. An app that builds its own
// wasm module around the engine hands that module over instead of the one
// that comes with this library.

export interface Engine {
  /** Starts looking for peers and serving them. False without a tracker. */
  connect(): boolean;
  /** Leaves the swarm, telling the trackers and every peer. */
  disconnect(): void;
  connected(): boolean;
  /** The snapshot's manifest id, 64 hex digits. */
  id(): string;
  /** A whole file of the snapshot. */
  read(path: string): Promise<Uint8Array>;
  /** JSON: `[path, length, firstBlock][]`, in order. */
  files(): string;
  onRead(listener: (path: string, start: number, end: number, fileLength: number) => void): void;
  /** `from`: a peer's connection number, -1 for HTTP, -2 for the cache. */
  onBlock(listener: (path: string, block: number, from: number) => void): void;
  /** JSON: see {@link Stats}. */
  stats(): string;
  /** Which blocks are held: a bitmap, block 0 the top bit of the first byte. */
  have(): Uint8Array;
  storage(): Promise<string>;
  registerParquet(table: string, path: string): Promise<void>;
  /** Runs one SQL statement; the rows come back as a JSON array of objects. */
  query(sql: string): Promise<string>;
}

export interface Stats {
  peers: number;
  held: number;
  inMemory: number;
  blocks: number;
  fromPeers: number;
  fromHttp: number;
  fromCache: number;
  lost: number;
  served: number;
  cache: boolean;
  /** Null when the engine is not in the swarm. */
  link: { open: number; connecting: number; tracker: boolean; trackers: number } | null;
}

export interface EngineOptions {
  id?: string;
  name?: string;
  bases?: string[];
  trackers?: string[];
  iceServers?: RTCIceServer[];
  cache?: string | false;
  peers?: boolean;
}

/** A wasm module with the engine in it: what wasm-bindgen writes for peerquet's web crate. */
export interface Wasm<E extends Engine = Engine> {
  Engine: {
    open(options: EngineOptions): Promise<E>;
    publish(options: EngineOptions, files: [string, Uint8Array][]): Promise<E>;
  };
  /** Checks a pointer and returns it in full, as JSON. Throws on one it can't read. */
  readPointer(text: string, key?: string): string;
}

/** A file of a snapshot, as the engine lists it. */
export interface FileInfo { path: string; length: number; first: number; blocks: number }

export const BLOCK = 16384;

export const filesOf = (engine: Engine): FileInfo[] =>
  (JSON.parse(engine.files()) as [string, number, number][]).map(([path, length, first]) =>
    ({ path, length, first, blocks: Math.ceil(length / BLOCK) }));

export const statsOf = (engine: Engine): Stats => JSON.parse(engine.stats()) as Stats;

/**
 * The engine that comes with this library (`engine/` beside its scripts).
 * A release has it; a build of the scripts alone does not.
 */
export async function loadEngine(): Promise<Wasm> {
  const base = new URL('./engine/', import.meta.url);
  const module = await import(new URL('peerquet.js', base).href);
  await module.default({ module_or_path: new URL('peerquet_bg.wasm', base) });
  return module as Wasm;
}
