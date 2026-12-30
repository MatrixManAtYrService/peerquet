# peerquet-ui

The parts every page over peerquet needs, so that an app is only what is its
own. This is where to start when building an app: a release carries the
engine with it, so the app itself needs no Rust. TypeScript, no framework, no
bundler: ES modules and their types.

- **The link.** What a page is given is one JSON object, its params: a
  peerquet pointer, plus any keys the app adds. A link carries it in the
  fragment (`#params=…`), where the server never sees it.
- **The session.** Opens the snapshot, and holds the one switch that says
  whether this tab talks to peers. It is off when a session starts.
- **Typed data.** The app says once which files are tables and what their
  columns hold, and reads rows with those types.
- **`<peerquet-ui>`.** Four views of the swarm: `params`, `peers`, `chunks`
  and `debug`. `layout="tabs"` is a strip across the top; `layout="panes"`
  lays them all open.

```html
<peerquet-ui id="swarm" layout="tabs"></peerquet-ui>
<script type="module">
  import { loadEngine, defineModel, Data } from './peerquet-ui/index.js';

  const model = defineModel({
    tables: { events: { path: 'events.parquet', columns: { tid: 'number', seeders: 'number' } } },
  });
  const opened = await document.getElementById('swarm').start({ wasm: await loadEngine(), model });
  if (opened) {
    const data = new Data(opened.session.engine, model);
    const rows = await data.rows('events', { where: 'tid = 500', limit: 10 });   // { tid, seeders }[]
  }
</script>
```

`start()` resolves with null when nothing is open yet: the params view is
showing, and says why (no link, a link that can't be read, or a snapshot
only peers have while peers are off).

## Getting it

- **A release** (`peerquet-ui-<version>.tar.gz`, on the repository's
  releases page) has the scripts and the engine, built. Unpack it beside
  your page.
- **A Nix flake input** (this repository). `packages.<system>.ui` is the same
  thing as a folder; `packages.<system>.ui-js` is the scripts alone, for an
  app that builds its own wasm module around the engine and hands it to
  `start()`.

## Working on it

`nix develop` at the repository's root, then in `ui/`: `tsc` builds into
`dist/` and `tsc --watch` keeps it built. The version is the workspace's, in
the root `Cargo.toml`; `package.json` repeats it.
