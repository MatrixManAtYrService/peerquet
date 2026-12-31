# peerquet

SQL over Parquet files in the browser, fetched lazily by byte range from HTTP mirrors, local browser storage, and a WebRTC peer swarm.

Every 16 KiB block is verified against a BitTorrent v2 (BEP 52) manifest before DataFusion ever sees a byte, and everything a browser reads is cached in IndexedDB and offered to other peers.

## What is here

- **Building a page over peerquet?** Start in [`ui/`](ui/README.md): the link a page is given, the peers switch, typed reads, and a `<peerquet-ui>` element showing the swarm. Its release carries the engine, so the app needs no Rust.
- **Publishing or seeding data?** The `peerquet` command, [below](#publishing-and-cli).
- **Working on the engine?** `crates/`: the verified store, the swarm, the wasm module and the command.

Each release has `peerquet-ui-<version>.tar.gz` (the scripts with the engine) and `peerquet-<version>-<system>.tar.gz` (the command). With Nix, the flake's packages are `cli` (also `default`), `engine`, `ui`, `ui-js` and `ui-tarball`.

## How it works

1. **Content-addressed snapshots (BEP 52):** `peerquet manifest <dir>` hashes every file into a SHA-256 Merkle tree of 16 KiB blocks and writes a standard BitTorrent v2 `info` dictionary to `.peerquet/manifest` (plus per-file leaf hashes under `.peerquet/hashes/` and a `.torrent` file). The SHA-256 of the manifest is the snapshot's `id`.
2. **Pointers for updates:** Because `id` changes whenever the data does, `peerquet pointer` writes a small `pointer.json` containing the current `id`, a monotonically increasing `seq`, HTTP mirror URLs (`bases`), and WebSocket `trackers`. A pointer can optionally be signed with an Ed25519 key (`peerquet keygen`) so it can be served from untrusted mirrors; `web/boot.js` checks the signature, refuses rollbacks to older `seq` values, and falls back to `localStorage` when offline. See [`docs/pointer.md`](docs/pointer.md).
3. **Lazy, verified range reads:** In the browser, Apache DataFusion runs in WebAssembly over a custom `ObjectStore` (`RangeStore`). A SQL query reads only the Parquet footers, row groups, and columns it needs:
   - Blocks already in memory or IndexedDB are served locally.
   - Missing blocks are fetched over HTTP mirrors (`FallbackSource` + `VerifiedSource`), verified against the manifest, cached in IndexedDB (keyed by file Merkle root so unchanged files carry over across snapshots), and announced to connected peers.
   - If HTTP mirrors fail—or none are configured—blocks and their BEP 52 Merkle proofs are fetched directly from WebRTC peers.
4. **Peer discovery and native seeding:** Peers speak the BitTorrent v2 peer wire protocol (BEP 3, 6, 9, 10, 52) over WebRTC data channels, discovering each other through any WebTorrent-compatible WebSocket tracker (such as `peerquet tracker`). A native seeder (`peerquet seed`) can serve a published folder over WebRTC directly from disk using `str0m`.

## Quick start

With Nix (sets up the pinned Rust toolchain and wasm C compiler for `zstd`):

```sh
nix develop
dev
```

Or with Cargo directly (requires Rust from [`rust-toolchain.toml`](rust-toolchain.toml) with the `wasm32-unknown-unknown` target, plus a `clang` and `llvm-ar` that can target `wasm32-unknown-unknown` via `CC_wasm32_unknown_unknown` / `AR_wasm32_unknown_unknown` for `zstd`):

```sh
cargo xtask dev
```

This builds the WASM bundle into `dist/`, generates a 2M-row sample `fixtures/events.parquet`, writes its manifest and `dist/pointer.json`, and starts a local server at `http://127.0.0.1:8787/` (static site at `/`, data at `/data/`, WebSocket tracker at `/tracker`).

Open `http://127.0.0.1:8787/` in one tab, then open `http://127.0.0.1:8787/?peers=only` in a second tab to query the dataset purely over WebRTC from the first tab.

Useful query parameters on the demo page:
- `?peers=share` (default) — read over HTTP and share blocks with peers
- `?peers=only` — disable HTTP data reads; fetch manifest and blocks from peers only
- `?peers=off` — HTTP only, no tracker/peers
- `?cache=off` — keep blocks in memory only (skip IndexedDB)
- `?pointer=<url>[,<url>...]` & `?key=<public-key-hex>` — override pointer URLs and signing key
- `?pane=shut` — start with the index block-map sidebar collapsed

## Publishing and CLI

```sh
# 1. Hash a folder of Parquet (or other) files; writes .peerquet/ and prints the snapshot id
peerquet manifest data/

# 2. (Optional) Generate an Ed25519 keypair once; secret goes to the file, public key is printed
peerquet keygen publisher.key

# 3. Write pointer.json pointing to the current snapshot
peerquet pointer data/ \
  --base https://data.example/index/ \
  --tracker wss://tracker.example/ \
  --key publisher.key \
  --out pointer.json

# Run a standalone WebTorrent WebSocket tracker
peerquet tracker --listen 0.0.0.0:8788

# Seed a published folder directly over WebRTC
peerquet seed data/ --tracker wss://tracker.example/ --udp-port 40000

# Serve a built site, data folder, and tracker together
peerquet serve --site dist --data data/ --listen 127.0.0.1:8787
```

A snapshot is an ordinary BitTorrent v2 torrent (`peerquet manifest` writes its `.torrent` file), so any client that speaks WebTorrent can seed it to pages too. Stock qBittorrent can't; [qbittorrent-webtorrent-flake](https://github.com/MatrixManAtYrService/qbittorrent-webtorrent-flake) builds one that can, and records what it takes for a browser to find it.

## Browser API

```js
import init, { Engine, readPointer } from './pkg/peerquet.js';
import { boot } from './boot.js';
import { attachPane } from './pane.js';

await init();

const found = await boot(readPointer, {
  pointers: ['https://example.org/pointer.json'],
  key: '<optional 64-hex-char Ed25519 public key>',
});

const engine = await Engine.open(found);
attachPane(engine); // optional live block-map sidebar

await engine.registerParquet('events', 'events.parquet');
const rows = JSON.parse(await engine.query('SELECT count(*) AS n FROM events'));
```

## Workspace layout

| Path | Role |
| --- | --- |
| `crates/core` | Bencode, BEP 52 Merkle trees, v2 manifest & piece layout, BitTorrent wire codec, signed pointers |
| `crates/swarm` | Sans-I/O BitTorrent v2 peer engine (`Node`) and async `Session` |
| `crates/store` | `ObjectStore` (`RangeStore`), `VerifiedSource`, `FallbackSource`, and `SwarmSource` |
| `crates/web` | WASM `Engine` bindings for DataFusion, plus JS WebRTC (`js/peers.js`) and IndexedDB (`js/cache.js`) shims |
| `crates/cli` | `peerquet` CLI (`manifest`, `pointer`, `keygen`, `seed`, `tracker`, `serve`) |
| `web/` | Demo page (`index.html`), pointer bootstrapper (`boot.js`), and block-map sidebar (`pane.js`) |
| `xtask/` | Dev tasks: `cargo xtask <dist \| fixtures \| dev \| check>` |
| `docs/` | Design notes: [`pointer.md`](docs/pointer.md), [`lazy-manifest.md`](docs/lazy-manifest.md) |

## Development

```sh
cargo xtask dist      # Build the release WASM module and copy web/ into dist/
cargo xtask fixtures  # Regenerate fixtures/events.parquet
cargo xtask dev       # Build, generate fixtures + manifest + pointer, and run the dev server
cargo xtask check     # Run rustfmt --check, clippy -D warnings, and workspace tests
```

## License

Dual-licensed under MIT or Apache-2.0.
