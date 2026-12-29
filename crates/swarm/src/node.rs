//! One participant in a snapshot's swarm.
//!
//! A node knows the snapshot's id and, to begin with, perhaps nothing else.
//! From peers it gets the manifest (checked against the id), then, for the
//! blocks it is asked to [`want`](Node::want), each block and the hashes that
//! prove it (checked against the manifest). Whatever it holds it serves to
//! any peer that asks. Nothing unchecked is ever stored or passed on, and a
//! peer that sends something that fails a check is dropped.
//!
//! Hashes travel in fixed spans: for a file of more than 512 blocks, runs of
//! 512 leaf hashes on 512-block boundaries, each with its proof to the root.
//! Because every node asks for the same spans, a node that has only part of
//! a file can still answer for the spans it has, proof included.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;

use bytes::Bytes;
use peerquet_core::manifest::{Layout, Manifest, Placed};
use peerquet_core::merkle::{self, Hash, Tree};
use peerquet_core::wire::{
    Decoder, ExtHandshake, Frame, Handshake, HashSpan, METADATA_PIECE, Message, Metadata,
    UT_METADATA,
};

use crate::bits::Bits;

/// The driver's name for a connection. Never reused for another.
pub type PeerKey = u64;

/// A manifest larger than this is not fetched.
const MAX_MANIFEST: u64 = 64 << 20;
/// Before the manifest says how many pieces there are, a peer's claims to
/// have pieces numbered beyond this are ignored (it bounds what they can
/// make us remember).
const MAX_EARLY_PIECE: u32 = 1 << 26;
/// Leaf hashes are asked for this many at a time (the most BEP 52 allows).
const SPAN: u32 = 512;
/// How many requests from peers may wait on the cache at once; past this
/// they are refused.
const MAX_OWED: usize = 1024;

#[derive(Debug, Clone)]
pub struct Config {
    pub peer_id: [u8; 20],
    /// A peer that owes an answer and has sent nothing useful for this many
    /// milliseconds is dropped, and what it owed is asked of someone else.
    pub timeout: u64,
    /// How many block requests may be outstanding with one peer.
    pub per_peer: usize,
    /// Whether the driver keeps blocks somewhere lasting (see
    /// [`Output::Save`]), and if so how many blocks that are safely there
    /// are also kept in memory. Without one, every block stays in memory.
    pub cache: Option<usize>,
}

impl Config {
    pub fn new(peer_id: [u8; 20]) -> Self {
        Config {
            peer_id,
            timeout: 15_000,
            per_peer: 32,
            cache: None,
        }
    }
}

/// What the driver must do, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Output {
    Send(PeerKey, Vec<u8>),
    Close(PeerKey),
    Event(Event),
    /// Fetch a block from the cache, and with it the hash span of that
    /// number (see [`Output::Save`]) if one is named; then call
    /// [`Node::loaded`], whether or not it was found.
    Load {
        at: BlockRef,
        span: Option<u32>,
    },
    /// Keep a block in the cache, then call [`Node::saved`]. The first block
    /// saved from each run of a file's blocks comes with the hashes that
    /// prove the run, to be kept under the file's root and this number.
    Save {
        at: BlockRef,
        data: Bytes,
        span: Option<(u32, Vec<Hash>)>,
    },
}

/// A block, by its number in this snapshot and by what a cache should file
/// it under: its file's root and its place in the file, which stay the same
/// from one snapshot to the next when the file does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockRef {
    pub piece: u32,
    pub root: Hash,
    pub block: u32,
}

/// What happened, for whoever is watching (a waiting read, the page's map).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// The manifest is known.
    Ready,
    /// A peer finished its handshake.
    PeerUp(PeerKey),
    /// A peer is gone, whoever ended it.
    PeerDown(PeerKey),
    /// A block was asked of a peer.
    Asked { piece: u32, peer: PeerKey },
    /// A block was checked and stored. `from` is `None` for one added locally.
    Block { piece: u32, from: Option<PeerKey> },
    /// A block came back from the cache, passed its check and is in memory.
    Loaded { piece: u32 },
    /// A block thought to be held turned out not to be: the cache had lost
    /// or damaged it, or could not take it.
    Lost { piece: u32 },
    /// A block was sent to a peer that asked.
    Served { piece: u32, peer: PeerKey },
}

/// What a peer has said it holds.
#[derive(Debug)]
enum Has {
    Nothing,
    All,
    Bits(Bits),
    /// A bitfield that arrived before the manifest did, when its proper
    /// length wasn't known yet.
    Raw(Vec<u8>),
}

#[derive(Debug)]
struct Peer {
    decoder: Decoder,
    /// Whether this end opened the connection.
    ours: bool,
    /// Their handshake, once it has arrived.
    hello: Option<Handshake>,
    has: Has,
    /// Whether they have told us not to ask for blocks (the default).
    choking: bool,
    /// The extension id they want `ut_metadata` messages sent under.
    ut_metadata: Option<u8>,
    metadata_size: Option<u64>,
    /// They refused to give us the manifest.
    no_metadata: bool,
    /// Hash spans they refused.
    no_hashes: BTreeSet<(usize, u32)>,
    /// How many block requests they owe us.
    asked: usize,
    /// When they last sent something we had asked for.
    progress: u64,
}

impl Peer {
    fn has(&self, piece: u32) -> bool {
        match &self.has {
            Has::Nothing | Has::Raw(_) => false,
            Has::All => true,
            Has::Bits(bits) => bits.get(piece),
        }
    }
}

/// A file's block hashes: all of them, or the spans fetched so far (each
/// stored as it arrived, leaves then proof, so it can be passed on).
#[derive(Debug)]
enum FileHashes {
    Full(Tree),
    Spans(BTreeMap<u32, Vec<Hash>>),
}

#[derive(Debug)]
struct MetaFetch {
    peer: PeerKey,
    size: usize,
    pieces: Vec<Option<Vec<u8>>>,
    progress: u64,
}

/// How many leaf hashes travel (and are cached) together for this file:
/// span `n` is the hashes of blocks `n * span_len ..`, then their proof.
pub fn span_len(file: &Placed) -> u32 {
    SPAN.min(1 << file.height())
}

/// The block being loaded to bring a hash span in, and who asked for what.
type OwedHashes = (u32, Vec<(PeerKey, HashSpan)>);

#[derive(Debug)]
pub struct Node {
    cfg: Config,
    id: Hash,
    now: u64,
    encoded: Option<Arc<Vec<u8>>>,
    layout: Option<Arc<Layout>>,
    meta: Option<MetaFetch>,
    /// By file (for files with identical contents, the first of them).
    hashes: HashMap<usize, FileHashes>,
    /// The blocks in memory. With a cache, `have` can say more.
    blocks: HashMap<u32, Bytes>,
    have: Bits,
    /// Blocks asked of the cache, and whether a reader wants each (if not,
    /// only peers do).
    loading: HashMap<u32, bool>,
    /// Peers' requests waiting on the cache: who, and which part.
    owed: HashMap<u32, Vec<(PeerKey, u32, u32)>>,
    /// Blocks in memory that may be forgotten, oldest first.
    evictable: VecDeque<u32>,
    /// Of those, the ones the cache failed to keep: forgetting one loses it.
    volatile: HashSet<u32>,
    /// Hash spans the cache has, or has been sent.
    spans_saved: HashSet<(usize, u32)>,
    /// Peers' requests for hashes that are in the cache and not in memory:
    /// by span, with the block being loaded to bring the span in.
    owed_hashes: HashMap<(usize, u32), OwedHashes>,
    peers: BTreeMap<PeerKey, Peer>,
    wanted: BTreeSet<u32>,
    /// Blocks asked for: of whom, and when.
    asked: HashMap<u32, (PeerKey, u64)>,
    /// Hash spans asked for, likewise.
    hash_asked: HashMap<(usize, u32), (PeerKey, u64)>,
    /// Blocks that arrived before the hashes that can check them.
    held: BTreeMap<u32, (Vec<u8>, PeerKey)>,
    out: VecDeque<Output>,
}

impl Node {
    pub fn new(id: Hash, cfg: Config) -> Self {
        Node {
            cfg,
            id,
            now: 0,
            encoded: None,
            layout: None,
            meta: None,
            hashes: HashMap::new(),
            blocks: HashMap::new(),
            have: Bits::default(),
            loading: HashMap::new(),
            owed: HashMap::new(),
            evictable: VecDeque::new(),
            volatile: HashSet::new(),
            spans_saved: HashSet::new(),
            owed_hashes: HashMap::new(),
            peers: BTreeMap::new(),
            wanted: BTreeSet::new(),
            asked: HashMap::new(),
            hash_asked: HashMap::new(),
            held: BTreeMap::new(),
            out: VecDeque::new(),
        }
    }

    /// The snapshot's name among peers and trackers: its id cut to 20 bytes.
    pub fn info_hash(&self) -> [u8; 20] {
        self.id[..20].try_into().unwrap()
    }

    // ---- what the node holds ----

    pub fn layout(&self) -> Option<&Arc<Layout>> {
        self.layout.as_ref()
    }

    /// The manifest's bytes, once known.
    pub fn manifest(&self) -> Option<&Arc<Vec<u8>>> {
        self.encoded.as_ref()
    }

    /// Whether a block is held, in memory or in the cache.
    pub fn has(&self, piece: u32) -> bool {
        self.have.get(piece)
    }

    /// A block, if it is in memory. One that is held but not in memory
    /// arrives (see [`Event::Loaded`]) after it is [wanted](Node::want).
    pub fn block(&self, piece: u32) -> Option<Bytes> {
        self.blocks.get(&piece).cloned()
    }

    /// Which blocks are held, as a `bitfield` message would say it.
    pub fn have(&self) -> &[u8] {
        self.have.as_bytes()
    }

    /// How many blocks are held.
    pub fn held_blocks(&self) -> u32 {
        self.have.count()
    }

    /// How many of them are in memory (all of them, without a cache).
    pub fn blocks_in_memory(&self) -> usize {
        self.blocks.len()
    }

    /// Connections that have finished their handshake.
    pub fn peer_count(&self) -> usize {
        self.peers.values().filter(|p| p.hello.is_some()).count()
    }

    /// Gives the node the manifest (a seeder has it from disk; a reader may
    /// have it from elsewhere). Refused unless it is the one the id names.
    pub fn set_manifest(&mut self, encoded: Vec<u8>) -> Result<(), String> {
        if self.layout.is_some() {
            return Ok(());
        }
        if Manifest::id_of(&encoded) != self.id {
            return Err("not the manifest this id names".into());
        }
        let manifest = Manifest::decode(&encoded).map_err(|e| e.to_string())?;
        let layout = Layout::new(&manifest).ok_or("the snapshot has too many blocks")?;
        self.have = Bits::new(layout.pieces);
        for peer in self.peers.values_mut() {
            if let Has::Raw(raw) = &peer.has {
                // Sized by guesswork until now; take the bits that fit.
                let mut sized = raw.clone();
                sized.resize((layout.pieces as usize).div_ceil(8), 0);
                peer.has = Bits::from_bytes(&sized, layout.pieces).map_or(Has::Nothing, Has::Bits);
            }
        }
        let size = encoded.len() as u64;
        self.encoded = Some(Arc::new(encoded));
        self.layout = Some(Arc::new(layout));
        self.meta = None;
        // Peers that connected earlier were told we had no manifest to give.
        let ready: Vec<PeerKey> = self.ready_peers().collect();
        for key in ready {
            if self.peers[&key].hello.as_ref().unwrap().extensions() {
                self.send_ext_handshake(key, Some(size));
            }
        }
        self.out.push_back(Output::Event(Event::Ready));
        self.schedule();
        Ok(())
    }

    /// Gives the node a file's whole leaf layer. Refused unless it hashes to
    /// the file's root.
    pub fn add_leaves(&mut self, file: usize, leaves: &[Hash]) -> bool {
        let Some(layout) = self.layout.clone() else {
            return false;
        };
        let Some(placed) = layout.files.get(file) else {
            return false;
        };
        let key = self.hash_file(&layout, file);
        if matches!(self.hashes.get(&key), Some(FileHashes::Full(_))) {
            return true;
        }
        match Tree::new(leaves) {
            Some(tree)
                if leaves.len() == placed.blocks as usize && Some(tree.root()) == placed.root =>
            {
                self.hashes.insert(key, FileHashes::Full(tree));
                self.check_held(key);
                true
            }
            _ => false,
        }
    }

    /// Gives the node a block from somewhere other than a peer. Refused
    /// unless its hash is known and matches.
    pub fn add_block(&mut self, piece: u32, data: Bytes) -> bool {
        if self.have.get(piece) {
            return true;
        }
        let Some(leaf) = self.leaf_of(piece) else {
            return false;
        };
        if !merkle::check_block(&data, &leaf) {
            return false;
        }
        self.store(piece, data, None);
        true
    }

    /// Asks for a block: from the cache if it is there, from peers if not.
    /// It stays wanted until it arrives.
    pub fn want(&mut self, piece: u32) {
        if self.blocks.contains_key(&piece) {
            return;
        }
        if self.have.get(piece) {
            return self.load(piece, true);
        }
        if self.wanted.insert(piece) {
            self.schedule();
        }
    }

    // ---- what the cache reports ----

    /// Tells the node what the cache holds: for each file root, a bitmap of
    /// its blocks (block 0 is the top bit of the first byte). Each is taken
    /// on trust until it is loaded, and checked then.
    pub fn cached(&mut self, held: &HashMap<Hash, Vec<u8>>) {
        let Some(layout) = self.layout.clone() else {
            return;
        };
        if self.cfg.cache.is_none() {
            return;
        }
        let mut found = Vec::new();
        for placed in &layout.files {
            let Some(bits) = placed.root.and_then(|root| held.get(&root)) else {
                continue;
            };
            for block in 0..placed.blocks {
                let set = bits
                    .get(block as usize / 8)
                    .is_some_and(|byte| byte & (0x80 >> (block % 8)) != 0);
                let piece = placed.first + block;
                // What is already being fetched from peers is left to them.
                if set && !self.have.get(piece) && !self.wanted.contains(&piece) {
                    self.have.set(piece);
                    found.push(piece);
                }
            }
        }
        let ready: Vec<PeerKey> = self.ready_peers().collect();
        for key in ready {
            for piece in &found {
                self.send(key, Message::Have(*piece));
            }
        }
    }

    /// The cache's answer to [`Output::Load`]: the block and the hash span,
    /// or `None` for whichever it doesn't have. Both are checked.
    pub fn loaded(&mut self, piece: u32, data: Option<Bytes>, hashes: Option<Vec<Hash>>) {
        let Some(for_reader) = self.loading.remove(&piece) else {
            return;
        };
        let layout = self.layout.clone().unwrap();
        let (file, block) = layout.locate(piece).unwrap();
        let placed = &layout.files[file];
        if let Some(hashes) = hashes
            && placed.blocks > 1
            && self.leaf(&layout, file, block).is_none()
        {
            let key = self.hash_file(&layout, file);
            let length = span_len(placed);
            let number = block / length;
            let root = placed.root.unwrap();
            if merkle::check_span(&root, placed.height(), number * length, length, &hashes) {
                self.spans_saved.insert((key, number));
                self.insert_span(key, number, length, hashes);
            }
        }
        // Peers that were waiting for these hashes get them, or are told no.
        let span = (self.hash_file(&layout, file), block / span_len(placed));
        if self
            .owed_hashes
            .get(&span)
            .is_some_and(|(p, _)| *p == piece)
        {
            let (_, waiting) = self.owed_hashes.remove(&span).unwrap();
            for (key, asked) in waiting {
                if self.peers.contains_key(&key) {
                    let answer = match self.hashes_for(&asked) {
                        Some(hashes) => Message::Hashes(asked, hashes),
                        None => Message::HashReject(asked),
                    };
                    self.send(key, answer);
                }
            }
        }
        let leaf = self.leaf(&layout, file, block);
        let good = data.filter(|data| leaf.is_some_and(|leaf| merkle::check_block(data, &leaf)));
        let owed = self.owed.remove(&piece).unwrap_or_default();
        match good {
            Some(data) => {
                self.blocks.insert(piece, data.clone());
                self.keep(piece);
                for (key, begin, length) in owed {
                    if self.peers.contains_key(&key) {
                        self.serve(key, piece, begin, length, &data);
                    }
                }
                self.out.push_back(Output::Event(Event::Loaded { piece }));
            }
            None => {
                self.have.clear(piece);
                for (key, begin, length) in owed {
                    self.refuse(key, piece, begin, length);
                }
                self.out.push_back(Output::Event(Event::Lost { piece }));
                if for_reader {
                    self.wanted.insert(piece);
                }
            }
        }
        self.schedule();
    }

    /// The cache's answer to [`Output::Save`]: whether it kept the block.
    pub fn saved(&mut self, piece: u32, ok: bool) {
        if self.blocks.contains_key(&piece) {
            if !ok {
                self.volatile.insert(piece);
            }
            self.keep(piece);
        }
    }

    // ---- what the driver reports ----

    /// A connection is open. `initiated`: whether this end opened it (in
    /// WebRTC terms, made the offer); the two ends must disagree about it.
    pub fn peer_connected(&mut self, key: PeerKey, initiated: bool) {
        self.peers.insert(
            key,
            Peer {
                decoder: Decoder::default(),
                ours: initiated,
                hello: None,
                has: Has::Nothing,
                choking: true,
                ut_metadata: None,
                metadata_size: None,
                no_metadata: false,
                no_hashes: BTreeSet::new(),
                asked: 0,
                progress: self.now,
            },
        );
        let hello = Handshake::new(self.info_hash(), self.cfg.peer_id);
        self.out.push_back(Output::Send(key, hello.encode()));
    }

    pub fn peer_data(&mut self, key: PeerKey, bytes: &[u8]) {
        match self.peers.get_mut(&key) {
            Some(peer) => peer.decoder.push(bytes),
            None => return,
        }
        loop {
            // A message can get its sender dropped, so look it up each time.
            let Some(peer) = self.peers.get_mut(&key) else {
                return;
            };
            match peer.decoder.frame() {
                Ok(Some(Frame::Handshake(hello))) => self.on_handshake(key, hello),
                Ok(Some(Frame::Message(message))) => self.on_message(key, message),
                Ok(None) => return,
                Err(_) => return self.drop_peer(key, true),
            }
        }
    }

    pub fn peer_closed(&mut self, key: PeerKey) {
        self.drop_peer(key, false);
    }

    /// Tells the node the time, in milliseconds on any steady clock.
    pub fn tick(&mut self, now: u64) {
        self.now = now;
        let timeout = self.cfg.timeout;
        let late = |since: u64, peer: Option<&Peer>| {
            now.saturating_sub(since.max(peer.map_or(0, |p| p.progress))) > timeout
        };
        let mut gone = BTreeSet::new();
        for (peer, since) in self.asked.values().chain(self.hash_asked.values()) {
            if late(*since, self.peers.get(peer)) {
                gone.insert(*peer);
            }
        }
        if let Some(meta) = &self.meta
            && now.saturating_sub(meta.progress) > timeout
        {
            gone.insert(meta.peer);
        }
        for key in gone {
            self.drop_peer(key, true);
        }
        self.schedule();
    }

    pub fn poll(&mut self) -> Option<Output> {
        self.out.pop_front()
    }

    // ---- internals ----

    fn send(&mut self, key: PeerKey, message: Message) {
        self.out.push_back(Output::Send(key, message.encode()));
    }

    fn send_ext_handshake(&mut self, key: PeerKey, metadata_size: Option<u64>) {
        let payload = ExtHandshake {
            ut_metadata: Some(UT_METADATA),
            metadata_size,
        }
        .encode();
        self.send(key, Message::Extended { id: 0, payload });
    }

    fn ready_peers(&self) -> impl Iterator<Item = PeerKey> + '_ {
        self.peers
            .iter()
            .filter(|(_, p)| p.hello.is_some())
            .map(|(k, _)| *k)
    }

    /// Where a file's hashes are kept: under the first file with its root.
    fn hash_file(&self, layout: &Layout, file: usize) -> usize {
        layout.files[file]
            .root
            .and_then(|root| layout.file_with_root(&root))
            .unwrap_or(file)
    }

    fn leaf(&self, layout: &Layout, file: usize, block: u32) -> Option<Hash> {
        let placed = &layout.files[file];
        if placed.blocks == 1 {
            return placed.root;
        }
        match self.hashes.get(&self.hash_file(layout, file))? {
            FileHashes::Full(tree) => tree.leaves().get(block as usize).copied(),
            FileHashes::Spans(spans) => {
                let len = span_len(placed);
                spans.get(&(block / len)).map(|s| s[(block % len) as usize])
            }
        }
    }

    fn leaf_of(&self, piece: u32) -> Option<Hash> {
        let layout = self.layout.as_ref()?;
        let (file, block) = layout.locate(piece)?;
        self.leaf(layout, file, block)
    }

    /// Asks the cache for a block that is held but not in memory.
    fn load(&mut self, piece: u32, for_reader: bool) {
        if let Some(wanted) = self.loading.get_mut(&piece) {
            *wanted |= for_reader;
            return;
        }
        let layout = self.layout.clone().unwrap();
        let (file, block) = layout.locate(piece).unwrap();
        let placed = &layout.files[file];
        let span = self
            .leaf(&layout, file, block)
            .is_none()
            .then(|| block / span_len(placed));
        self.loading.insert(piece, for_reader);
        let at = BlockRef {
            piece,
            root: placed.root.unwrap(),
            block,
        };
        self.out.push_back(Output::Load { at, span });
    }

    /// Marks a block in memory as one that may be forgotten, forgetting the
    /// oldest such to make room.
    fn keep(&mut self, piece: u32) {
        let Some(limit) = self.cfg.cache else {
            return;
        };
        // Never the one just added: whoever it is for hasn't seen it yet.
        while self.evictable.len() >= limit.max(1) {
            let old = self.evictable.pop_front().unwrap();
            self.blocks.remove(&old);
            if self.volatile.remove(&old) {
                self.have.clear(old);
                self.out
                    .push_back(Output::Event(Event::Lost { piece: old }));
            }
        }
        self.evictable.push_back(piece);
    }

    /// Sends the cache a block just stored, with its hash span if the cache
    /// doesn't have that yet.
    fn save(&mut self, piece: u32, data: Bytes) {
        let layout = self.layout.clone().unwrap();
        let (file, block) = layout.locate(piece).unwrap();
        let placed = &layout.files[file];
        let key = self.hash_file(&layout, file);
        let length = span_len(placed);
        let number = block / length;
        let span = (placed.blocks > 1 && !self.spans_saved.contains(&(key, number)))
            .then(|| match self.hashes.get(&key)? {
                FileHashes::Full(tree) => tree.span(
                    number * length,
                    length,
                    merkle::proof_layers(placed.height()),
                ),
                FileHashes::Spans(spans) => spans.get(&number).cloned(),
            })
            .flatten();
        if span.is_some() {
            self.spans_saved.insert((key, number));
        }
        let at = BlockRef {
            piece,
            root: placed.root.unwrap(),
            block,
        };
        self.out.push_back(Output::Save {
            at,
            data,
            span: span.map(|hashes| (number, hashes)),
        });
    }

    /// Answers a peer's request for part of a block that is in memory.
    fn serve(&mut self, key: PeerKey, piece: u32, begin: u32, length: u32, block: &Bytes) {
        let end = (begin as usize).checked_add(length as usize);
        match end.filter(|end| length > 0 && *end <= block.len()) {
            Some(end) => {
                let data = block[begin as usize..end].to_vec();
                self.send(key, Message::Piece { piece, begin, data });
                self.out
                    .push_back(Output::Event(Event::Served { piece, peer: key }));
            }
            None => self.refuse(key, piece, begin, length),
        }
    }

    fn refuse(&mut self, key: PeerKey, piece: u32, begin: u32, length: u32) {
        let fast = self
            .peers
            .get(&key)
            .and_then(|p| p.hello.as_ref())
            .is_some_and(|h| h.fast());
        if fast {
            self.send(
                key,
                Message::Reject {
                    piece,
                    begin,
                    length,
                },
            );
        }
    }

    fn store(&mut self, piece: u32, data: Bytes, from: Option<PeerKey>) {
        self.blocks.insert(piece, data.clone());
        self.have.set(piece);
        if self.cfg.cache.is_some() {
            self.save(piece, data);
        }
        self.wanted.remove(&piece);
        self.held.remove(&piece);
        if let Some((peer, _)) = self.asked.remove(&piece)
            && let Some(peer) = self.peers.get_mut(&peer)
        {
            peer.asked -= 1;
        }
        let ready: Vec<PeerKey> = self.ready_peers().collect();
        for key in ready {
            self.send(key, Message::Have(piece));
        }
        self.out
            .push_back(Output::Event(Event::Block { piece, from }));
    }

    /// Checks the blocks that were waiting for a file's hashes.
    fn check_held(&mut self, hash_file: usize) {
        let Some(layout) = self.layout.clone() else {
            return;
        };
        let waiting: Vec<u32> = self.held.keys().copied().collect();
        for piece in waiting {
            let (file, block) = layout.locate(piece).unwrap();
            if self.hash_file(&layout, file) != hash_file {
                continue;
            }
            let Some(leaf) = self.leaf(&layout, file, block) else {
                continue;
            };
            let (data, from) = self.held.remove(&piece).unwrap();
            if merkle::check_block(&data, &leaf) {
                self.store(piece, data.into(), Some(from));
            } else {
                self.drop_peer(from, true);
            }
        }
    }

    fn drop_peer(&mut self, key: PeerKey, close: bool) {
        let Some(peer) = self.peers.remove(&key) else {
            return;
        };
        self.asked.retain(|_, (p, _)| *p != key);
        self.hash_asked.retain(|_, (p, _)| *p != key);
        if self.meta.as_ref().is_some_and(|m| m.peer == key) {
            self.meta = None;
        }
        if close {
            self.out.push_back(Output::Close(key));
        }
        if peer.hello.is_some() {
            self.out.push_back(Output::Event(Event::PeerDown(key)));
        }
        self.schedule();
    }

    fn on_handshake(&mut self, key: PeerKey, hello: Handshake) {
        // libtorrent names no swarm (twenty zero bytes) in the first
        // handshake it sends to an address when the torrent is v2 only: it
        // takes the peer for a v1 one until it has heard otherwise, and
        // there is no v1 hash to send. The connection was arranged for this
        // swarm, and what comes over it is checked against the manifest
        // whatever the peer calls itself, so that is let through.
        let unnamed = hello.info_hash == [0; 20];
        let other_swarm = !unnamed && hello.info_hash != self.info_hash();
        if other_swarm || hello.peer_id == self.cfg.peer_id {
            return self.drop_peer(key, true);
        }
        // Two nodes can connect to each other at the same moment and end up
        // with two connections. Both must pick the same one to drop, or each
        // drops the one the other kept: the survivor is the one opened by
        // the node with the lower peer id. (Twice from the same side: the
        // opener drops its later one, and the other side waits for that.)
        let twin = self
            .peers
            .iter()
            .find(|(_, p)| p.hello.as_ref().is_some_and(|h| h.peer_id == hello.peer_id))
            .map(|(k, p)| (*k, p.ours));
        if let Some((twin, twin_ours)) = twin {
            let ours = self.peers[&key].ours;
            let we_are_lower = self.cfg.peer_id < hello.peer_id;
            if ours != twin_ours {
                if ours == we_are_lower {
                    self.drop_peer(twin, true);
                } else {
                    return self.drop_peer(key, true);
                }
            } else if ours {
                return self.drop_peer(key, true);
            }
        }
        let (extensions, fast) = (hello.extensions(), hello.fast());
        self.peers.get_mut(&key).unwrap().hello = Some(hello);
        if extensions {
            self.send_ext_handshake(key, self.encoded.as_ref().map(|e| e.len() as u64));
        }
        let held = self.have.count();
        if held > 0 && self.have.is_full() && fast {
            self.send(key, Message::HaveAll);
        } else if held > 0 {
            self.send(key, Message::Bitfield(self.have.as_bytes().to_vec()));
        } else if fast {
            self.send(key, Message::HaveNone);
        }
        // Everyone may ask, and we always might.
        self.send(key, Message::Unchoke);
        self.send(key, Message::Interested);
        self.out.push_back(Output::Event(Event::PeerUp(key)));
        self.schedule();
    }

    fn on_message(&mut self, key: PeerKey, message: Message) {
        if self.peers[&key].hello.is_none() {
            return self.drop_peer(key, true);
        }
        let pieces = self.layout.as_ref().map(|l| l.pieces);
        match message {
            Message::KeepAlive
            | Message::Interested
            | Message::NotInterested
            | Message::Cancel { .. }
            | Message::Unknown(_) => {}
            Message::Choke => {
                self.peers.get_mut(&key).unwrap().choking = true;
                self.peers.get_mut(&key).unwrap().asked = 0;
                self.asked.retain(|_, (p, _)| *p != key);
                self.schedule();
            }
            Message::Unchoke => {
                self.peers.get_mut(&key).unwrap().choking = false;
                self.schedule();
            }
            Message::HaveAll => {
                self.peers.get_mut(&key).unwrap().has = Has::All;
                self.schedule();
            }
            Message::HaveNone => self.peers.get_mut(&key).unwrap().has = Has::Nothing,
            Message::Bitfield(bytes) => {
                let has = match pieces {
                    None => Has::Raw(bytes),
                    Some(pieces) => match Bits::from_bytes(&bytes, pieces) {
                        Some(bits) => Has::Bits(bits),
                        None => return self.drop_peer(key, true),
                    },
                };
                self.peers.get_mut(&key).unwrap().has = has;
                self.schedule();
            }
            Message::Have(piece) => {
                let peer = self.peers.get_mut(&key).unwrap();
                match (&mut peer.has, pieces) {
                    (Has::All, _) => {}
                    (Has::Bits(bits), _) => bits.set(piece),
                    (Has::Raw(raw), _) => {
                        if piece < MAX_EARLY_PIECE {
                            let byte = piece as usize / 8;
                            if raw.len() <= byte {
                                raw.resize(byte + 1, 0);
                            }
                            raw[byte] |= 0x80 >> (piece % 8);
                        }
                    }
                    (Has::Nothing, Some(pieces)) => {
                        let mut bits = Bits::new(pieces);
                        bits.set(piece);
                        peer.has = Has::Bits(bits);
                    }
                    (Has::Nothing, None) => {
                        peer.has = Has::Raw(Vec::new());
                        return self.on_message(key, Message::Have(piece));
                    }
                }
                if self.wanted.contains(&piece) {
                    self.schedule();
                }
            }
            Message::Request {
                piece,
                begin,
                length,
            } => {
                let waiting: usize = self.owed.values().map(Vec::len).sum();
                if let Some(block) = self.blocks.get(&piece).cloned() {
                    self.serve(key, piece, begin, length, &block);
                } else if self.have.get(piece) && waiting < MAX_OWED {
                    self.owed
                        .entry(piece)
                        .or_default()
                        .push((key, begin, length));
                    self.load(piece, false);
                } else {
                    self.refuse(key, piece, begin, length);
                }
            }
            Message::Reject { piece, .. } => {
                if self.asked.get(&piece).is_some_and(|(p, _)| *p == key) {
                    self.asked.remove(&piece);
                    let peer = self.peers.get_mut(&key).unwrap();
                    peer.asked -= 1;
                    // They don't have it after all.
                    if let (Has::All, Some(pieces)) = (&peer.has, pieces) {
                        peer.has = Has::Bits(Bits::full(pieces));
                    }
                    if let Has::Bits(bits) = &mut peer.has {
                        bits.clear(piece);
                    }
                    self.schedule();
                }
            }
            Message::Piece { piece, begin, data } => self.on_block(key, piece, begin, data),
            Message::HashRequest(span) => match self.hashes_for(&span) {
                Some(hashes) => self.send(key, Message::Hashes(span, hashes)),
                None => match self.block_to_load_for(&span) {
                    // The cache has them: fetch them with one of their blocks.
                    Some((at, piece)) => {
                        let (_, waiting) =
                            self.owed_hashes.entry(at).or_insert((piece, Vec::new()));
                        waiting.push((key, span));
                        self.load(piece, false);
                    }
                    None => self.send(key, Message::HashReject(span)),
                },
            },
            Message::Hashes(span, hashes) => self.on_hashes(key, span, hashes),
            Message::HashReject(span) => {
                let Some(asked) = self.span_key(&span) else {
                    return;
                };
                if self.hash_asked.get(&asked).is_some_and(|(p, _)| *p == key) {
                    self.hash_asked.remove(&asked);
                    self.peers.get_mut(&key).unwrap().no_hashes.insert(asked);
                    self.schedule();
                }
            }
            Message::Extended { id: 0, payload } => {
                if let Some(hello) = ExtHandshake::decode(&payload) {
                    let peer = self.peers.get_mut(&key).unwrap();
                    peer.ut_metadata = hello.ut_metadata;
                    peer.metadata_size = hello.metadata_size;
                    self.schedule();
                }
            }
            Message::Extended { id, payload } => {
                if id == UT_METADATA
                    && let Some(message) = Metadata::decode(&payload)
                {
                    self.on_metadata(key, message);
                }
            }
        }
    }

    fn on_block(&mut self, key: PeerKey, piece: u32, begin: u32, data: Vec<u8>) {
        // Only what was asked of this peer; anything else is ignored rather
        // than punished, since an answer can cross with a timeout.
        if self.asked.get(&piece).is_none_or(|(p, _)| *p != key) {
            return;
        }
        let layout = self.layout.clone().unwrap();
        let (file, block) = layout.locate(piece).unwrap();
        if begin != 0 || data.len() != layout.files[file].block_len(block) {
            return self.drop_peer(key, true);
        }
        self.peers.get_mut(&key).unwrap().progress = self.now;
        match self.leaf(&layout, file, block) {
            Some(leaf) if merkle::check_block(&data, &leaf) => {
                self.store(piece, data.into(), Some(key));
                self.schedule();
            }
            Some(_) => self.drop_peer(key, true),
            None => {
                self.asked.remove(&piece);
                self.peers.get_mut(&key).unwrap().asked -= 1;
                self.held.insert(piece, (data, key));
                self.schedule();
            }
        }
    }

    /// The (file, span number) a hash message is about, if it is one of the
    /// spans this code asks for.
    fn span_key(&self, span: &HashSpan) -> Option<(usize, u32)> {
        let layout = self.layout.as_ref()?;
        let file = layout.file_with_root(&span.root)?;
        let len = span_len(&layout.files[file]);
        let ours = span.base == 0
            && len > 1
            && span.length == len
            && span.index.is_multiple_of(len)
            && span.index < layout.files[file].blocks;
        ours.then_some((file, span.index / len))
    }

    /// For a span of hashes that is not in memory: a block held in the
    /// cache whose loading would bring the span with it, if there is one.
    fn block_to_load_for(&self, span: &HashSpan) -> Option<((usize, u32), u32)> {
        self.cfg.cache?;
        let (file, number) = self.span_key(span)?;
        if self
            .owed_hashes
            .values()
            .map(|(_, w)| w.len())
            .sum::<usize>()
            >= MAX_OWED
        {
            return None;
        }
        let layout = self.layout.as_ref()?;
        let placed = &layout.files[file];
        let length = span_len(placed);
        let blocks = number * length..((number + 1) * length).min(placed.blocks);
        // Any file with these contents will do: they share the hashes.
        let held = layout
            .files
            .iter()
            .filter(|f| f.root == placed.root)
            .flat_map(|f| blocks.clone().map(|b| f.first + b))
            .find(|piece| self.have.get(*piece) && !self.blocks.contains_key(piece))?;
        Some(((file, number), held))
    }

    fn hashes_for(&self, span: &HashSpan) -> Option<Vec<Hash>> {
        let layout = self.layout.as_ref()?;
        let file = layout.file_with_root(&span.root)?;
        if span.base != 0 || span.length > SPAN {
            return None;
        }
        match self.hashes.get(&file)? {
            FileHashes::Full(tree) => tree.span(span.index, span.length, span.proof_layers),
            FileHashes::Spans(spans) => {
                let (_, number) = self.span_key(span)?;
                let stored = spans.get(&number)?;
                // Stored with its whole proof; give as much as was asked for.
                let covered = span.length.trailing_zeros();
                let uncles = (span.proof_layers + 1)
                    .saturating_sub(covered)
                    .min(layout.files[file].height() - covered);
                Some(stored[..(span.length + uncles) as usize].to_vec())
            }
        }
    }

    fn on_hashes(&mut self, key: PeerKey, span: HashSpan, hashes: Vec<Hash>) {
        let Some((file, number)) = self.span_key(&span) else {
            return;
        };
        let layout = self.layout.clone().unwrap();
        let placed = &layout.files[file];
        if self
            .hash_asked
            .get(&(file, number))
            .is_some_and(|(p, _)| *p == key)
        {
            self.hash_asked.remove(&(file, number));
        }
        if self.leaf(&layout, file, span.index).is_some() {
            return;
        }
        let root = placed.root.unwrap();
        if !merkle::check_span(&root, placed.height(), span.index, span.length, &hashes) {
            return self.drop_peer(key, true);
        }
        self.peers.get_mut(&key).unwrap().progress = self.now;
        self.insert_span(file, number, span.length, hashes);
        self.schedule();
    }

    /// Keeps a hash span that has passed its check, and checks the blocks
    /// that were waiting for it.
    fn insert_span(&mut self, file: usize, number: u32, length: u32, hashes: Vec<Hash>) {
        let blocks = self.layout.as_ref().unwrap().files[file].blocks;
        let entry = self
            .hashes
            .entry(file)
            .or_insert_with(|| FileHashes::Spans(BTreeMap::new()));
        if let FileHashes::Spans(spans) = entry {
            spans.insert(number, hashes);
            // With every span in hand the whole tree can be rebuilt, and
            // then any request answered, not only these spans.
            if spans.len() as u32 == blocks.div_ceil(length) {
                let mut leaves: Vec<Hash> = spans
                    .values()
                    .flat_map(|s| s[..length as usize].iter().copied())
                    .collect();
                leaves.truncate(blocks as usize);
                *entry = FileHashes::Full(Tree::new(&leaves).unwrap());
            }
        }
        self.check_held(file);
    }

    fn on_metadata(&mut self, key: PeerKey, message: Metadata) {
        match message {
            Metadata::Request { piece } => {
                let part = self.encoded.as_ref().and_then(|encoded| {
                    let start = (piece as usize).checked_mul(METADATA_PIECE)?;
                    (start < encoded.len()).then(|| Metadata::Data {
                        piece,
                        total_size: encoded.len() as u64,
                        data: encoded[start..(start + METADATA_PIECE).min(encoded.len())].to_vec(),
                    })
                });
                let Some(id) = self.peers[&key].ut_metadata else {
                    return;
                };
                let payload = part.unwrap_or(Metadata::Reject { piece }).encode();
                self.send(key, Message::Extended { id, payload });
            }
            Metadata::Reject { .. } => {
                if self.meta.as_ref().is_some_and(|m| m.peer == key) {
                    self.meta = None;
                    self.peers.get_mut(&key).unwrap().no_metadata = true;
                    self.schedule();
                }
            }
            Metadata::Data { piece, data, .. } => {
                let now = self.now;
                let Some(meta) = self.meta.as_mut().filter(|m| m.peer == key) else {
                    return;
                };
                let start = piece as usize * METADATA_PIECE;
                let fits = (piece as usize) < meta.pieces.len()
                    && data.len() == METADATA_PIECE.min(meta.size - start);
                if !fits {
                    return self.drop_peer(key, true);
                }
                meta.pieces[piece as usize] = Some(data);
                meta.progress = now;
                if meta.pieces.iter().all(Option::is_some) {
                    let encoded = self
                        .meta
                        .take()
                        .unwrap()
                        .pieces
                        .into_iter()
                        .flatten()
                        .flatten();
                    if self.set_manifest(encoded.collect()).is_err() {
                        self.drop_peer(key, true);
                    }
                }
            }
        }
    }

    /// Asks one peer for the whole manifest.
    fn fetch_manifest(&mut self) {
        if self.meta.is_some() {
            return;
        }
        let source = self.peers.iter().find_map(|(key, p)| {
            let size = p.metadata_size.filter(|s| (1..=MAX_MANIFEST).contains(s))?;
            (!p.no_metadata).then_some((*key, p.ut_metadata?, size as usize))
        });
        let Some((key, id, size)) = source else {
            return;
        };
        let pieces = size.div_ceil(METADATA_PIECE);
        for piece in 0..pieces as u32 {
            let payload = Metadata::Request { piece }.encode();
            self.send(key, Message::Extended { id, payload });
        }
        self.meta = Some(MetaFetch {
            peer: key,
            size,
            pieces: vec![None; pieces],
            progress: self.now,
        });
    }

    /// Asks peers for whatever is wanted and not yet asked for.
    fn schedule(&mut self) {
        let Some(layout) = self.layout.clone() else {
            return self.fetch_manifest();
        };
        if self.wanted.is_empty() {
            return;
        }
        let per_peer = self.cfg.per_peer;
        let mut free: usize = self
            .peers
            .values()
            .filter(|p| p.hello.is_some() && !p.choking)
            .map(|p| per_peer.saturating_sub(p.asked))
            .sum();
        let wanted: Vec<u32> = self.wanted.iter().copied().collect();
        for piece in wanted {
            let (file, block) = layout.locate(piece).unwrap();
            let placed = &layout.files[file];
            if self.leaf(&layout, file, block).is_none() {
                let hash_file = self.hash_file(&layout, file);
                let span = (hash_file, block / span_len(placed));
                if !self.hash_asked.contains_key(&span) {
                    // Whoever has the block has checked it, so has its hashes.
                    let source = self
                        .peers
                        .iter()
                        .find(|(_, p)| {
                            p.hello.is_some() && p.has(piece) && !p.no_hashes.contains(&span)
                        })
                        .map(|(key, _)| *key);
                    if let Some(key) = source {
                        let length = span_len(placed);
                        let request = HashSpan {
                            root: placed.root.unwrap(),
                            base: 0,
                            index: span.1 * length,
                            length,
                            proof_layers: merkle::proof_layers(placed.height()),
                        };
                        self.send(key, Message::HashRequest(request));
                        self.hash_asked.insert(span, (key, self.now));
                    }
                }
            }
            if free == 0 || self.asked.contains_key(&piece) || self.held.contains_key(&piece) {
                continue;
            }
            let source = self
                .peers
                .iter()
                .filter(|(_, p)| {
                    p.hello.is_some() && !p.choking && p.asked < per_peer && p.has(piece)
                })
                .min_by_key(|(key, p)| (p.asked, **key))
                .map(|(key, _)| *key);
            if let Some(key) = source {
                let length = placed.block_len(block) as u32;
                self.send(
                    key,
                    Message::Request {
                        piece,
                        begin: 0,
                        length,
                    },
                );
                self.asked.insert(piece, (key, self.now));
                self.peers.get_mut(&key).unwrap().asked += 1;
                free -= 1;
                self.out
                    .push_back(Output::Event(Event::Asked { piece, peer: key }));
            }
        }
    }
}
