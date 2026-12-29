//! A [`Node`] for async callers.
//!
//! The driver (WebRTC glue in a browser, an in-memory network in tests)
//! reports connections, bytes and time through [`Session`]'s methods and
//! receives what to send through a [`Transport`]. Readers call
//! [`Session::read`] and get a future that resolves when peers have supplied
//! every block the range touches.

use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use bytes::{Bytes, BytesMut};
use futures::channel::oneshot;
use peerquet_core::manifest::Layout;
use peerquet_core::merkle::{BLOCK_SIZE, Hash};

use crate::node::{BlockRef, Event, Node, Output, PeerKey};

/// Where a session's outgoing bytes go. Called with the session locked, so
/// an implementation must not call back into the session before returning.
pub trait Transport: Send {
    fn send(&mut self, peer: PeerKey, bytes: Vec<u8>);
    fn close(&mut self, peer: PeerKey);
}

/// Somewhere lasting to keep blocks (a browser's storage, a disk). Called
/// with the session locked, like a [`Transport`]; it answers later, through
/// [`Session::loaded`] and [`Session::saved`], and must always answer.
pub trait Cache: Send {
    /// Fetch a block, and the hash span of that number kept under the same
    /// root if one is named.
    fn load(&mut self, at: BlockRef, span: Option<u32>);
    /// Keep a block, and the hash span that comes with it.
    fn save(&mut self, at: BlockRef, data: Bytes, span: Option<(u32, Vec<Hash>)>);
}

pub type Listener = Box<dyn FnMut(&Event) + Send>;

struct Waiter {
    missing: BTreeSet<u32>,
    /// The blocks, taken as they turn up: with a cache, memory may let go
    /// of one before the rest are in.
    got: HashMap<u32, Bytes>,
    /// When a block this read waits for last arrived.
    progress: u64,
    /// Whether to give up (with `None`) if the cache turns out to have lost
    /// a block, instead of waiting for a peer to supply it.
    held_only: bool,
    done: oneshot::Sender<Result<Option<HashMap<u32, Bytes>>, String>>,
}

struct State {
    node: Node,
    now: u64,
    /// A read that sees no block arrive for this long fails, as does opening
    /// a snapshot whose manifest no peer supplies in this time.
    patience: u64,
    waiters: Vec<Waiter>,
    ready: Vec<(u64, oneshot::Sender<Result<(), String>>)>,
    transport: Box<dyn Transport>,
    cache: Option<Box<dyn Cache>>,
    listener: Option<Listener>,
}

#[derive(Clone)]
pub struct Session {
    state: Arc<Mutex<State>>,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Session")
    }
}

impl Session {
    pub fn new(node: Node, transport: Box<dyn Transport>) -> Self {
        Session::build(node, transport, None)
    }

    /// A session whose blocks are kept in `cache`. The node must have been
    /// made with [`Config::cache`](crate::Config) set.
    pub fn with_cache(node: Node, transport: Box<dyn Transport>, cache: Box<dyn Cache>) -> Self {
        Session::build(node, transport, Some(cache))
    }

    fn build(node: Node, transport: Box<dyn Transport>, cache: Option<Box<dyn Cache>>) -> Self {
        Session {
            state: Arc::new(Mutex::new(State {
                node,
                now: 0,
                patience: 30_000,
                waiters: Vec::new(),
                ready: Vec::new(),
                transport,
                cache,
                listener: None,
            })),
        }
    }

    /// How long a read waits without progress before failing, in ms.
    pub fn set_patience(&self, ms: u64) {
        self.state.lock().unwrap().patience = ms;
    }

    /// Called for everything the node reports, after it has been acted on.
    pub fn on_event(&self, listener: Listener) {
        self.state.lock().unwrap().listener = Some(listener);
    }

    /// Runs `f` on the node, then carries out whatever the node asks for.
    pub fn with<R>(&self, f: impl FnOnce(&mut Node) -> R) -> R {
        let mut guard = self.state.lock().unwrap();
        let state = &mut *guard;
        let result = f(&mut state.node);
        while let Some(output) = state.node.poll() {
            match output {
                Output::Send(peer, bytes) => state.transport.send(peer, bytes),
                Output::Close(peer) => state.transport.close(peer),
                Output::Load { at, span } => {
                    if let Some(cache) = &mut state.cache {
                        cache.load(at, span);
                    }
                }
                Output::Save { at, data, span } => {
                    if let Some(cache) = &mut state.cache {
                        cache.save(at, data, span);
                    }
                }
                Output::Event(event) => {
                    match &event {
                        Event::Ready => {
                            for (_, done) in state.ready.drain(..) {
                                let _ = done.send(Ok(()));
                            }
                        }
                        Event::Block { piece, .. } | Event::Loaded { piece } => {
                            let now = state.now;
                            if let Some(data) = state.node.block(*piece) {
                                for waiter in &mut state.waiters {
                                    if waiter.missing.remove(piece) {
                                        waiter.got.insert(*piece, data.clone());
                                        waiter.progress = now;
                                    }
                                }
                            }
                            let (done, waiting) = std::mem::take(&mut state.waiters)
                                .into_iter()
                                .partition(|w| w.missing.is_empty());
                            state.waiters = waiting;
                            for waiter in done {
                                let _ = waiter.done.send(Ok(Some(waiter.got)));
                            }
                        }
                        Event::Lost { piece } => {
                            let (lost, waiting) = std::mem::take(&mut state.waiters)
                                .into_iter()
                                .partition(|w| w.held_only && w.missing.contains(piece));
                            state.waiters = waiting;
                            for waiter in lost {
                                let _ = waiter.done.send(Ok(None));
                            }
                        }
                        _ => {}
                    }
                    if let Some(listener) = &mut state.listener {
                        listener(&event);
                    }
                }
            }
        }
        result
    }

    // ---- for the driver ----

    /// `initiated`: whether this end opened the connection.
    pub fn connected(&self, peer: PeerKey, initiated: bool) {
        self.with(|node| node.peer_connected(peer, initiated));
    }

    pub fn received(&self, peer: PeerKey, bytes: &[u8]) {
        self.with(|node| node.peer_data(peer, bytes));
    }

    pub fn closed(&self, peer: PeerKey) {
        self.with(|node| node.peer_closed(peer));
    }

    /// Tells the session the time (ms on a steady clock). Call it a few
    /// times a second: timeouts are only noticed here.
    pub fn tick(&self, now: u64) {
        self.with(|node| node.tick(now));
        let mut state = self.state.lock().unwrap();
        state.now = now;
        let patience = state.patience;
        let late = |since: u64| now.saturating_sub(since) > patience;
        let (failed, waiting) = std::mem::take(&mut state.waiters)
            .into_iter()
            .partition(|w| late(w.progress));
        state.waiters = waiting;
        let peers = state.node.peer_count();
        for waiter in failed {
            let _ = waiter.done.send(Err(format!(
                "none of {peers} connected peers supplied a block in {} seconds",
                patience / 1000
            )));
        }
        let (failed, waiting) = std::mem::take(&mut state.ready)
            .into_iter()
            .partition(|(since, _)| late(*since));
        state.ready = waiting;
        for (_, done) in failed {
            let _ = done.send(Err(format!(
                "none of {peers} connected peers supplied the manifest in {} seconds",
                patience / 1000
            )));
        }
    }

    // ---- for the cache ----

    /// What the cache holds, by file root: see [`Node::cached`].
    pub fn cached(&self, held: &HashMap<Hash, Vec<u8>>) {
        self.with(|node| node.cached(held));
    }

    /// The answer to [`Cache::load`]; `None` for what wasn't there.
    pub fn loaded(&self, piece: u32, data: Option<Bytes>, hashes: Option<Vec<Hash>>) {
        self.with(|node| node.loaded(piece, data, hashes));
    }

    /// The answer to [`Cache::save`].
    pub fn saved(&self, piece: u32, ok: bool) {
        self.with(|node| node.saved(piece, ok));
    }

    // ---- for readers ----

    pub fn layout(&self) -> Option<Arc<Layout>> {
        self.state.lock().unwrap().node.layout().cloned()
    }

    /// Resolves once the manifest is known, with the snapshot's layout.
    pub fn ready(&self) -> impl Future<Output = Result<Arc<Layout>, String>> + Send + 'static {
        let mut state = self.state.lock().unwrap();
        let waiting = if state.node.layout().is_some() {
            None
        } else {
            let (done, wait) = oneshot::channel();
            let now = state.now;
            state.ready.push((now, done));
            Some(wait)
        };
        drop(state);
        let session = self.clone();
        async move {
            if let Some(wait) = waiting {
                wait.await.map_err(|_| "the session ended".to_string())??;
            }
            Ok(session.layout().unwrap())
        }
    }

    /// Whether every block `range` of the file touches is already held.
    pub fn holds(&self, path: &str, range: &Range<u64>) -> bool {
        let state = self.state.lock().unwrap();
        let Some(layout) = state.node.layout() else {
            return false;
        };
        pieces(layout, path, range).is_ok_and(|mut p| p.all(|piece| state.node.has(piece)))
    }

    /// The bytes of `range` of the file at `path`, fetched from peers as
    /// needed. Every block is checked before any of it is returned.
    pub fn read(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> impl Future<Output = Result<Bytes, String>> + Send + 'static {
        let read = self.read_from(path, range, false);
        async move { Ok(read.await?.expect("only a held-only read gives up")) }
    }

    /// As [`read`](Self::read) for a range that is [held](Self::holds), by a
    /// caller with somewhere else to turn: `None` if the cache has lost one
    /// of the blocks, rather than waiting for a peer to supply it.
    pub fn read_held(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> impl Future<Output = Result<Option<Bytes>, String>> + Send + 'static {
        self.read_from(path, range, true)
    }

    fn read_from(
        &self,
        path: &str,
        range: Range<u64>,
        held_only: bool,
    ) -> impl Future<Output = Result<Option<Bytes>, String>> + Send + 'static {
        let session = self.clone();
        let path = path.to_string();
        async move {
            let layout = session.layout().ok_or("the manifest is not known yet")?;
            let wanted: Vec<u32> = pieces(&layout, &path, &range)?.collect();
            let (done, wait) = oneshot::channel();
            {
                let mut state = session.state.lock().unwrap();
                let mut got = HashMap::new();
                let mut missing = BTreeSet::new();
                for piece in &wanted {
                    match state.node.block(*piece) {
                        Some(data) => drop(got.insert(*piece, data)),
                        None => {
                            state.node.want(*piece);
                            missing.insert(*piece);
                        }
                    }
                }
                if missing.is_empty() {
                    let _ = done.send(Ok(Some(got)));
                } else {
                    let progress = state.now;
                    state.waiters.push(Waiter {
                        missing,
                        got,
                        progress,
                        held_only,
                        done,
                    });
                }
            }
            // Now that the read is waiting, send what the node asked for.
            session.with(|_| ());
            let got = wait
                .await
                .map_err(|_| "the session ended".to_string())?
                .map_err(|e| format!("{path}: {e}"))?;
            let Some(got) = got else {
                return Ok(None);
            };
            let first = range.start / BLOCK_SIZE as u64 * BLOCK_SIZE as u64;
            let mut out = BytesMut::with_capacity(wanted.len() * BLOCK_SIZE);
            for piece in wanted {
                out.extend_from_slice(got.get(&piece).ok_or("a block went missing")?);
            }
            let start = (range.start - first) as usize;
            Ok(Some(
                out.freeze()
                    .slice(start..start + (range.end - range.start) as usize),
            ))
        }
    }

    // ---- for whoever has data from elsewhere (HTTP, disk) ----

    /// Hands the session the manifest. Refused unless it matches the id.
    pub fn set_manifest(&self, encoded: Vec<u8>) -> Result<(), String> {
        self.with(|node| node.set_manifest(encoded))
    }

    /// Hands the session a file's leaf hashes and some of its blocks: `data`
    /// starts at block `first_block` and is whole blocks (but for the
    /// file's last). Everything is checked again; returns whether all of it
    /// was accepted.
    pub fn add(&self, path: &str, leaves: &[Hash], first_block: u32, data: &Bytes) -> bool {
        self.with(|node| {
            let Some(layout) = node.layout().cloned() else {
                return false;
            };
            let Some(file) = layout.file(path) else {
                return false;
            };
            let placed = &layout.files[file];
            let blocks = data.len().div_ceil(BLOCK_SIZE) as u32;
            if first_block + blocks > placed.blocks || !node.add_leaves(file, leaves) {
                return false;
            }
            (0..blocks).all(|i| {
                let start = i as usize * BLOCK_SIZE;
                let end = (start + BLOCK_SIZE).min(data.len());
                node.add_block(placed.first + first_block + i, data.slice(start..end))
            })
        })
    }
}

/// The piece numbers a byte range of a file touches.
fn pieces(
    layout: &Layout,
    path: &str,
    range: &Range<u64>,
) -> Result<impl Iterator<Item = u32> + use<>, String> {
    let file = layout
        .file(path)
        .ok_or_else(|| format!("{path} is not in the manifest"))?;
    let placed = &layout.files[file];
    if range.start >= range.end || range.end > placed.length {
        return Err(format!("{path}: a read outside the file"));
    }
    let first = (range.start / BLOCK_SIZE as u64) as u32;
    let last = ((range.end - 1) / BLOCK_SIZE as u64) as u32;
    Ok(placed.first + first..=placed.first + last)
}
