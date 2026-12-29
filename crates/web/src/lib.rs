//! The browser build: DataFusion reading Parquet through [`RangeStore`], as
//! one wasm module with a small JS face. Everything it reads is checked
//! against the manifest the page names, whether it came over HTTP or from a
//! peer, and everything it holds is offered to peers.
//!
//! ```js
//! const engine = await Engine.open({
//!   id: manifestId,                                  // 64 hex digits
//!   bases: [new URL('data/', location.href).href],   // optional: read over HTTP
//!   trackers: ['wss://tracker.example/'],            // optional: find peers here
//!   iceServers: [{ urls: 'stun:stun.example:3478' }], // optional: for peers behind NAT
//!   cache: 'peerquet',                               // optional: false for none
//! });
//! engine.onRead((path, start, end, fileLen) => { ... });
//! engine.onBlock((path, block, from) => { ... });    // -1 HTTP, -2 the cache
//! await engine.registerParquet('events', 'events.parquet');
//! const rows = JSON.parse(await engine.query('select count(*) n from events'));
//! ```
//!
//! With `bases`, reads go over HTTP (and to peers when that fails), and what
//! is read is shared with peers. Without, the manifest and every block come
//! from peers. `readPointer` turns a pointer file into these options. Either way, what has been read is kept in the browser's
//! storage, so after a reload it is neither fetched again nor lost to peers.

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use bytes::Bytes;
use datafusion::arrow::json::ArrayWriter;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::*;
use futures::FutureExt;
use futures::future::BoxFuture;
use js_sys::{Function, Reflect};
use peerquet_core::manifest::{Layout, Manifest, describe};
use peerquet_core::merkle::Hash;
use peerquet_store::fallback::FallbackSource;
use peerquet_store::swarm::SwarmSource;
use peerquet_store::verified::{VerifiedSource, hashes_path, parse_id};
use peerquet_store::{RangeSource, RangeStore, SourceError};
use peerquet_swarm::{Config, Event, Node, Session};
use wasm_bindgen::prelude::*;

mod cache;
mod fetch;
mod peers;

/// How many blocks that are safely in the cache also stay in memory (64 MiB).
const MEMORY: usize = 4096;

/// The scheme and host the store is registered under; tables are
/// `peerquet://data/<path>`.
pub const ROOT: &str = "peerquet://data";

fn js_err(e: impl std::fmt::Display) -> JsError {
    JsError::new(&e.to_string())
}

fn json_string(s: &str) -> String {
    let mut out = String::from('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// A JS value held where Rust wants `Send`: by the store, which DataFusion
/// polls, and by the session. The module runs on one thread, which is what
/// makes this sound.
pub(crate) struct Js<T>(pub T);
unsafe impl<T> Send for Js<T> {}
unsafe impl<T> Sync for Js<T> {}

/// The page's listeners for one kind of event.
type Callback = Arc<Mutex<Vec<Js<Function>>>>;

fn listeners(callback: &Callback) -> Vec<Function> {
    let listeners = callback.lock().unwrap();
    listeners.iter().map(|Js(f)| f.clone()).collect()
}

/// Where the blocks held came from, and how many were passed on.
#[derive(Default)]
struct Counts {
    from_peers: u64,
    from_http: u64,
    from_cache: u64,
    lost: u64,
    served: u64,
}

fn option(options: &JsValue, key: &str) -> Option<JsValue> {
    Reflect::get(options, &key.into())
        .ok()
        .filter(|v| !v.is_undefined() && !v.is_null())
}

fn text(options: &JsValue, key: &str) -> Option<String> {
    option(options, key).and_then(|v| v.as_string())
}

/// An option that may be given once under `one` or as an array under `many`.
fn list(options: &JsValue, one: &str, many: &str) -> Vec<String> {
    let many = option(options, many).map(|v| js_sys::Array::from(&v));
    let many = many
        .iter()
        .flat_map(|a| a.iter())
        .filter_map(|v| v.as_string());
    text(options, one).into_iter().chain(many).collect()
}

/// Files held in memory, as a source: what `Engine::publish` reads from.
#[derive(Debug)]
struct Memory(HashMap<String, Bytes>);

impl RangeSource for Memory {
    fn len(&self, path: &str) -> BoxFuture<'static, Result<Option<u64>, SourceError>> {
        let len = self.0.get(path).map(|data| data.len() as u64);
        async move { Ok(len) }.boxed()
    }

    fn read(
        &self,
        path: &str,
        range: std::ops::Range<u64>,
    ) -> BoxFuture<'static, Result<Bytes, SourceError>> {
        let data = self.0.get(path).cloned();
        async move {
            let data = data.ok_or("no such file")?;
            Ok(data.slice(range.start as usize..range.end as usize))
        }
        .boxed()
    }
}

/// What it takes to join the swarm, kept so that it can be joined, left
/// and joined again.
struct Link {
    handle: peers::Handle,
    trackers: Vec<String>,
    info_hash: [u8; 20],
    peer_id: [u8; 20],
    ice: Js<JsValue>,
}

impl Link {
    fn start(&self, session: &Session) -> peers::Swarm {
        peers::Swarm::start(
            session.clone(),
            self.handle.clone(),
            &self.trackers,
            self.info_hash,
            self.peer_id,
            &self.ice.0,
        )
    }
}

#[wasm_bindgen]
pub struct Engine {
    id: Hash,
    ctx: SessionContext,
    on_read: Callback,
    on_block: Callback,
    files: Vec<(String, u64, u32)>,
    session: Session,
    counts: Arc<Mutex<Counts>>,
    swarm: RefCell<Option<peers::Swarm>>,
    link: Link,
    // After the swarm, so peers are gone before the database closes.
    store: Option<cache::Store>,
}

/// Counts what the session reports and queues blocks for `onBlock`. The
/// session calls this while it is busy, when a JS callback that called back
/// into the engine would find it locked; so the callback runs later, from
/// the page's event loop.
fn watch(
    session: &Session,
    counts: Arc<Mutex<Counts>>,
    on_block: Callback,
    layout: Arc<OnceLock<Arc<Layout>>>,
) {
    let queue: Arc<Mutex<Vec<(u32, f64)>>> = Arc::default();
    session.on_event(Box::new(move |event| match event {
        Event::Served { .. } => counts.lock().unwrap().served += 1,
        Event::Lost { .. } => counts.lock().unwrap().lost += 1,
        Event::Block { piece, .. } | Event::Loaded { piece } => {
            let mut counts = counts.lock().unwrap();
            let from = match event {
                Event::Block {
                    from: Some(key), ..
                } => {
                    counts.from_peers += 1;
                    *key as f64
                }
                Event::Block { from: None, .. } => {
                    counts.from_http += 1;
                    -1.0
                }
                _ => {
                    counts.from_cache += 1;
                    -2.0
                }
            };
            if on_block.lock().unwrap().is_empty() {
                return;
            }
            let mut queued = queue.lock().unwrap();
            queued.push((*piece, from));
            if queued.len() > 1 {
                return;
            }
            let (queue, on_block, layout) = (queue.clone(), on_block.clone(), layout.clone());
            wasm_bindgen_futures::spawn_local(async move {
                let blocks = std::mem::take(&mut *queue.lock().unwrap());
                let Some(layout) = layout.get() else {
                    return;
                };
                let listeners = listeners(&on_block);
                for (piece, from) in blocks {
                    if let Some((file, block)) = layout.locate(piece) {
                        let path = JsValue::from_str(&layout.files[file].path);
                        for f in &listeners {
                            let _ = f.call3(
                                &JsValue::NULL,
                                &path,
                                &JsValue::from_f64(block as f64),
                                &JsValue::from_f64(from),
                            );
                        }
                    }
                }
            });
        }
        _ => {}
    }));
}

#[wasm_bindgen]
impl Engine {
    /// Opens a snapshot. `options`:
    ///
    /// - `id`: the snapshot's manifest id, 64 hex digits. It must reach the
    ///   page by a route the data's hosts and peers don't control, since it
    ///   is what everything from them is checked against.
    /// - `bases` (optional): URLs the data files' paths are relative to,
    ///   each ending in `/`, to read over HTTP. Each is a mirror of the
    ///   same files: one that fails is passed over for the next.
    /// - `trackers` (optional): WebTorrent trackers' `ws:` or `wss:` URLs,
    ///   to find peers.
    /// - `base`, `tracker`: one of either, for short.
    /// - `iceServers` (optional): as for `RTCPeerConnection`.
    /// - `cache` (optional): the name of the IndexedDB database to keep
    ///   blocks in (default `peerquet`), or `false` to keep them only in
    ///   memory. A browser that refuses storage is treated as `false`.
    ///
    /// At least one base or tracker is needed. Without a base this
    /// resolves once the manifest is known: at once if it is in the cache,
    /// and otherwise when a peer has supplied it.
    pub async fn open(options: JsValue) -> Result<Engine, JsError> {
        console_error_panic_hook::set_once();
        let id = text(&options, "id")
            .and_then(|id| parse_id(&id))
            .ok_or_else(|| JsError::new("the manifest id is not 64 hex digits"))?;
        let bases = list(&options, "base", "bases");
        let trackers = list(&options, "tracker", "trackers");
        if bases.is_empty() && trackers.is_empty() {
            return Err(JsError::new("neither a base URL nor a tracker was given"));
        }
        let mirrors: Vec<Arc<dyn RangeSource>> = bases
            .into_iter()
            .map(|base| Arc::new(fetch::FetchSource::new(base)) as _)
            .collect();
        Engine::start(id, mirrors, None, trackers, &options).await
    }

    /// Makes a snapshot of files this page has in memory and opens it:
    /// `files` is an array of `[path, Uint8Array]`. The engine holds every
    /// block, keeps them in the cache, and serves them to peers found
    /// through `options.trackers` for as long as it lives. `options` are
    /// `open`'s, less `id` and `bases`, and `name` (the snapshot's).
    /// [`Engine::id`] is what readers need.
    pub async fn publish(options: JsValue, files: js_sys::Array) -> Result<Engine, JsError> {
        console_error_panic_hook::set_once();
        let mut manifest = Manifest {
            name: text(&options, "name").unwrap_or_else(|| "snapshot".into()),
            files: Default::default(),
        };
        let mut held: HashMap<String, Bytes> = HashMap::new();
        for file in files.iter() {
            let pair = js_sys::Array::from(&file);
            let path = pair
                .get(0)
                .as_string()
                .ok_or_else(|| JsError::new("a file needs a path"))?;
            let data = pair
                .get(1)
                .dyn_into::<js_sys::Uint8Array>()
                .map_err(|_| JsError::new("a file's contents must be a Uint8Array"))?
                .to_vec();
            let (entry, leaves) = describe(&data);
            if let Some(root) = &entry.root {
                held.insert(hashes_path(root), leaves.into());
            }
            held.insert(path.clone(), data.into());
            manifest.files.insert(path, entry);
        }
        let paths: Vec<String> = manifest.files.keys().cloned().collect();
        let encoded = manifest.encode();
        let id = Manifest::id_of(&encoded);
        let memory: Arc<dyn RangeSource> = Arc::new(Memory(held));
        let trackers = list(&options, "tracker", "trackers");
        let engine = Engine::start(id, vec![memory], Some(encoded), trackers, &options).await?;
        // Read through the engine, each block becomes one it holds.
        for path in paths {
            engine.read(path).await?;
        }
        Ok(engine)
    }

    /// Starts looking for peers and serving them, if that is not already
    /// going on. False if the engine was given no tracker to find them by.
    pub fn connect(&self) -> bool {
        if self.link.trackers.is_empty() {
            return false;
        }
        let mut swarm = self.swarm.borrow_mut();
        if swarm.is_none() {
            *swarm = Some(self.link.start(&self.session));
        }
        true
    }

    /// Leaves the swarm: tells the trackers, and closes every peer's
    /// connection so that none is left waiting on this one. Reads go on
    /// from HTTP and the cache. Worth calling before the page goes away.
    pub fn disconnect(&self) {
        self.swarm.borrow_mut().take();
    }

    /// Whether peers are being looked for and served.
    pub fn connected(&self) -> bool {
        self.swarm.borrow().is_some()
    }

    /// The snapshot's manifest id, 64 hex digits.
    pub fn id(&self) -> String {
        peerquet_store::verified::hex(&self.id)
    }

    /// A whole file of the snapshot.
    pub async fn read(&self, path: String) -> Result<Vec<u8>, JsError> {
        use object_store::ObjectStoreExt;
        let url =
            datafusion::execution::object_store::ObjectStoreUrl::parse(ROOT).map_err(js_err)?;
        let store = self.ctx.runtime_env().object_store(&url).map_err(js_err)?;
        let found = store
            .get(&object_store::path::Path::from(path))
            .await
            .map_err(js_err)?;
        Ok(found.bytes().await.map_err(js_err)?.to_vec())
    }
    /// Every file in the snapshot, in order: a JSON array of
    /// `[path, length, first]`, where `first` is the number of the file's
    /// first block among all the snapshot's blocks (see [`Engine::have`]).
    pub fn files(&self) -> String {
        let items: Vec<String> = self
            .files
            .iter()
            .map(|(p, l, first)| format!("[{},{l},{first}]", json_string(p)))
            .collect();
        format!("[{}]", items.join(","))
    }

    /// Calls `f` for every read the engine makes, as it starts:
    /// `(path, start, end, fileLen)`. Listeners add up.
    #[wasm_bindgen(js_name = onRead)]
    pub fn on_read(&self, f: Function) {
        self.on_read.lock().unwrap().push(Js(f));
    }

    /// Calls `f` (listeners add up) for every 16 KiB block that arrives in
    /// memory and passes its check: `(path, block, from)`, where `block` counts from the start of
    /// the file and `from` is a peer's connection number, -1 for HTTP, or -2
    /// for the cache.
    #[wasm_bindgen(js_name = onBlock)]
    pub fn on_block(&self, f: Function) {
        self.on_block.lock().unwrap().push(Js(f));
    }

    /// Counts, as JSON: `peers` connected; blocks `held` of `blocks` in the
    /// snapshot, and how many of those are `inMemory`; how many came
    /// `fromPeers`, `fromHttp` and (read back) `fromCache`; how many the
    /// cache had `lost`; how many were `served` to peers; whether there is a
    /// `cache`; and `link`, the tracker and WebRTC state (null without a
    /// tracker).
    pub fn stats(&self) -> String {
        let (peers, held, memory) = self.session.with(|node| {
            (
                node.peer_count(),
                node.held_blocks(),
                node.blocks_in_memory(),
            )
        });
        let blocks = self.session.layout().map_or(0, |l| l.pieces);
        let counts = self.counts.lock().unwrap();
        let link = self.swarm.borrow().as_ref().and_then(|s| s.stats());
        format!(
            r#"{{"peers":{peers},"held":{held},"inMemory":{memory},"blocks":{blocks},"fromPeers":{},"fromHttp":{},"fromCache":{},"lost":{},"served":{},"cache":{},"link":{}}}"#,
            counts.from_peers,
            counts.from_http,
            counts.from_cache,
            counts.lost,
            counts.served,
            self.store.is_some(),
            link.as_deref().unwrap_or("null"),
        )
    }

    /// Which of the snapshot's blocks are held, in memory or in the cache:
    /// a bitmap over all of them in file order, block 0 the top bit of the
    /// first byte.
    pub fn have(&self) -> Vec<u8> {
        self.session.with(|node| node.have().to_vec())
    }

    /// Which blocks of a file are held: a bitmap, block 0 the top bit of
    /// the first byte. Undefined for a path not in the snapshot.
    pub fn held(&self, path: &str) -> Option<Vec<u8>> {
        let layout = self.session.layout()?;
        let placed = &layout.files[layout.file(path)?];
        let mut bits = vec![0u8; (placed.blocks as usize).div_ceil(8)];
        self.session.with(|node| {
            for block in (0..placed.blocks).filter(|b| node.has(placed.first + b)) {
                bits[block as usize / 8] |= 0x80 >> (block % 8);
            }
        });
        Some(bits)
    }

    /// Bytes this origin has stored and may store, as the browser estimates
    /// them: JSON `[used, quota]`, or `null` without a cache.
    #[wasm_bindgen(js_name = storage)]
    pub async fn storage(&self) -> String {
        let usage = match &self.store {
            Some(store) => store.usage().await,
            None => None,
        };
        usage.map_or("null".into(), |(used, quota)| format!("[{used},{quota}]"))
    }

    /// Makes the Parquet file at `path` (relative to the base) a table.
    #[wasm_bindgen(js_name = registerParquet)]
    pub async fn register_parquet(&self, table: String, path: String) -> Result<(), JsError> {
        self.ctx
            .register_parquet(&table, format!("{ROOT}/{path}"), Default::default())
            .await
            .map_err(js_err)
    }

    /// Runs one statement; the rows come back as a JSON array of objects.
    pub async fn query(&self, sql: String) -> Result<String, JsError> {
        let batches = self
            .ctx
            .sql(&sql)
            .await
            .map_err(js_err)?
            .collect()
            .await
            .map_err(js_err)?;
        let mut writer = ArrayWriter::new(Vec::new());
        writer
            .write_batches(&batches.iter().collect::<Vec<_>>())
            .map_err(js_err)?;
        writer.finish().map_err(js_err)?;
        String::from_utf8(writer.into_inner()).map_err(js_err)
    }
}

/// For Rust built on this crate into the same module; not part of the JS
/// face.
impl Engine {
    /// The context the snapshot's store is registered in, under [`ROOT`].
    pub fn context(&self) -> &SessionContext {
        &self.ctx
    }

    /// Opens the snapshot `id` over `mirrors` (none: from peers alone).
    /// `given` is its manifest, if the caller has it.
    async fn start(
        id: Hash,
        mirrors: Vec<Arc<dyn RangeSource>>,
        given: Option<Vec<u8>>,
        trackers: Vec<String>,
        options: &JsValue,
    ) -> Result<Engine, JsError> {
        let mut peer_id = *b"-PQ0001-000000000000";
        getrandom::fill(&mut peer_id[8..]).map_err(js_err)?;
        let (transport, handle) = peers::Swarm::transport();
        let option = |key: &str| option(options, key);
        let store = match option("cache") {
            Some(off) if off.is_falsy() => None,
            name => {
                let name = name.and_then(|n| n.as_string());
                cache::Store::open(name.as_deref().unwrap_or("peerquet"))
                    .await
                    .ok()
            }
        };
        let mut config = Config::new(peer_id);
        config.cache = store.as_ref().map(|_| MEMORY);
        let node = Node::new(id, config);
        let info_hash = node.info_hash();
        let session = match &store {
            Some(store) => Session::with_cache(node, Box::new(transport), store.cache()),
            None => Session::new(node, Box::new(transport)),
        };
        if let Some(store) = &store {
            store.attach(&session);
        }
        // A manifest from the cache is checked against the id like any other.
        let stored = match (&given, &store) {
            (None, Some(store)) => store.manifest(&id).await,
            _ => None,
        };
        let from_cache = stored.is_some();
        let kept = given
            .or(stored)
            .filter(|encoded| session.set_manifest(encoded.clone()).is_ok());
        let counts: Arc<Mutex<Counts>> = Arc::default();
        let on_block = Callback::default();
        let layout_cell: Arc<OnceLock<Arc<Layout>>> = Arc::default();
        watch(
            &session,
            counts.clone(),
            on_block.clone(),
            layout_cell.clone(),
        );
        // Peers are looked for from the start unless `peers` is false;
        // `connect` starts it later.
        let link = Link {
            handle,
            trackers,
            info_hash,
            peer_id,
            ice: Js(option("iceServers").unwrap_or(JsValue::UNDEFINED)),
        };
        let waiting = option("peers").is_some_and(|peers| peers.is_falsy());
        let swarm = (!waiting && !link.trackers.is_empty()).then(|| link.start(&session));

        let source = match mirrors.is_empty() {
            false => {
                let fetch = Arc::new(FallbackSource::new(mirrors));
                let http = match &kept {
                    Some(encoded) => {
                        VerifiedSource::with_manifest(fetch, id, encoded.clone().into())
                    }
                    None => VerifiedSource::open(fetch, id).await,
                };
                SwarmSource::with_http(session.clone(), Arc::new(http.map_err(js_err)?))
                    .map_err(js_err)?
            }
            true => {
                if swarm.is_none() && kept.is_none() {
                    return Err(JsError::new(
                        "only peers have this snapshot, and peers are off",
                    ));
                }
                session.ready().await.map_err(js_err)?;
                SwarmSource::new(session.clone())
            }
        };
        let layout = session.layout().expect("the manifest is known by now");
        let _ = layout_cell.set(layout.clone());
        if let Some(store) = &store {
            if !(from_cache && kept.is_some())
                && let Some(encoded) = session.with(|node| node.manifest().cloned())
            {
                store.put_manifest(&id, &encoded).await;
            }
            session.cached(&store.held().await);
        }
        let files = layout
            .files
            .iter()
            .map(|f| (f.path.clone(), f.length, f.first))
            .collect();
        let on_read = Callback::default();
        let observer = on_read.clone();
        let ranges = RangeStore::new(Arc::new(source)).with_observer(Arc::new(move |e| {
            let listeners = listeners(&observer);
            if listeners.is_empty() {
                return;
            }
            let args = js_sys::Array::of4(
                &JsValue::from_str(&e.path),
                &JsValue::from_f64(e.range.start as f64),
                &JsValue::from_f64(e.range.end as f64),
                &JsValue::from_f64(e.file_len as f64),
            );
            for f in listeners {
                let _ = f.apply(&JsValue::NULL, &args);
            }
        }));
        // No threads and no disk in a browser tab.
        let runtime = RuntimeEnvBuilder::new()
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
            )
            .build_arc()
            .map_err(js_err)?;
        let ctx = SessionContext::new_with_config_rt(
            SessionConfig::new().with_target_partitions(1),
            runtime,
        );
        ctx.register_object_store(&url::Url::parse(ROOT).unwrap(), Arc::new(ranges));
        Ok(Engine {
            id,
            ctx,
            on_read,
            on_block,
            files,
            session,
            counts,
            swarm: RefCell::new(swarm),
            link,
            store,
        })
    }
}

/// Forgets everything kept in the cache database of this name (default
/// `peerquet`). Close any engine using it first.
#[wasm_bindgen(js_name = clearCache)]
pub async fn clear_cache(name: Option<String>) -> Result<(), JsError> {
    cache::clear_cache(name.as_deref().unwrap_or("peerquet"))
        .await
        .map(drop)
        .map_err(|e| JsError::new(&format!("{e:?}")))
}

/// Reads a pointer file (see `peerquet pointer`), as JSON:
/// `{ id, seq, name, trackers, bases, stun, signed }`. With `key` (a public
/// key, 64 hex digits) the pointer must be signed by it; without, a
/// signature is not looked at and `signed` only says whether there is one.
#[wasm_bindgen(js_name = readPointer)]
pub fn read_pointer(text: &str, key: Option<String>) -> Result<String, JsError> {
    use peerquet_core::pointer::{Pointer, parse_key};
    let pointer = Pointer::from_json(text).map_err(js_err)?;
    if let Some(key) = key {
        let key = parse_key(&key).ok_or_else(|| JsError::new("the key is not 64 hex digits"))?;
        pointer.verify(&key).map_err(js_err)?;
    }
    let list = |items: &[String]| {
        let items: Vec<String> = items.iter().map(|s| json_string(s)).collect();
        format!("[{}]", items.join(","))
    };
    Ok(format!(
        r#"{{"id":"{}","seq":{},"name":{},"trackers":{},"bases":{},"stun":{},"signed":{}}}"#,
        peerquet_store::verified::hex(&pointer.id),
        pointer.seq,
        pointer.name.as_deref().map_or("null".into(), json_string),
        list(&pointer.trackers),
        list(&pointer.bases),
        list(&pointer.stun),
        pointer.signed.is_some(),
    ))
}
