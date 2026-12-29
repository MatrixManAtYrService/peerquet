//! Whole swarms on a simulated network. Nodes are the real engine; the
//! network is a queue of deliveries with made-up latencies, drawn from a
//! seeded generator, so a run can be repeated exactly. Peers misbehave by
//! having what they send altered or dropped on its way out.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap};

use bytes::Bytes;
use peerquet_core::manifest::{Layout, Manifest, describe};
use peerquet_core::merkle::{BLOCK_SIZE, Hash};
use peerquet_swarm::{BlockRef, Config, Event, Node, Output, PeerKey};

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// A snapshot's files, and everything derived from them.
struct Snapshot {
    files: BTreeMap<String, Vec<u8>>,
    encoded: Vec<u8>,
    id: Hash,
    layout: Layout,
}

impl Snapshot {
    fn new(sizes: &[(&str, usize)]) -> Snapshot {
        let mut rng = Rng(7);
        let files: BTreeMap<String, Vec<u8>> = sizes
            .iter()
            .map(|(path, len)| {
                let data = (0..*len).map(|_| rng.next() as u8).collect();
                (path.to_string(), data)
            })
            .collect();
        let manifest = Manifest {
            name: "sim".into(),
            files: files
                .iter()
                .map(|(path, data)| (path.clone(), describe(data).0))
                .collect(),
        };
        let encoded = manifest.encode();
        Snapshot {
            files,
            id: Manifest::id_of(&encoded),
            layout: Layout::new(&manifest).unwrap(),
            encoded,
        }
    }

    fn block(&self, piece: u32) -> &[u8] {
        let (file, block) = self.layout.locate(piece).unwrap();
        let placed = &self.layout.files[file];
        let start = block as usize * BLOCK_SIZE;
        &self.files[&placed.path][start..start + placed.block_len(block)]
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Fault {
    /// Sends blocks with a byte changed.
    CorruptBlocks,
    /// Sends hashes with a byte changed.
    CorruptHashes,
    /// Sends manifest pieces with a byte changed.
    CorruptManifest,
    /// Accepts requests and never answers them.
    Silent,
}

enum Delivery {
    Data(Vec<u8>),
    Closed,
    /// A cache's answers.
    Loaded(u32, Option<Bytes>, Option<Vec<Hash>>),
    Saved(u32, bool),
}

/// What a node's cache keeps. It outlives the node: a second node given the
/// same disk is the first one restarted.
#[derive(Default)]
struct Disk {
    blocks: HashMap<(Hash, u32), Bytes>,
    spans: HashMap<(Hash, u32), Vec<Hash>>,
    /// Which blocks it believes it has, by file root: what a restarted node
    /// is told. Kept apart from the blocks, as a real cache's index is, so
    /// the two can disagree.
    held: HashMap<Hash, Vec<u8>>,
    /// Takes nothing more.
    full: bool,
}

impl Disk {
    fn save(&mut self, root: Hash, block: u32, data: Bytes) {
        self.blocks.insert((root, block), data);
        let bits = self.held.entry(root).or_default();
        let byte = block as usize / 8;
        if bits.len() <= byte {
            bits.resize(byte + 1, 0);
        }
        bits[byte] |= 0x80 >> (block % 8);
    }
}

/// The connection number the simulation delivers a cache's answers under.
const CACHE: PeerKey = 0;

struct Sim {
    rng: Rng,
    now: u64,
    seq: u64,
    next_key: PeerKey,
    nodes: Vec<Node>,
    disks: Vec<Disk>,
    /// Which disk each node caches on, if any.
    disk_of: Vec<Option<usize>>,
    faults: HashMap<usize, Fault>,
    /// What each node should ask for once it knows the layout.
    wants: Vec<Vec<u32>>,
    asked: Vec<bool>,
    /// Each connection end, and the end it leads to.
    ends: HashMap<(usize, PeerKey), (usize, PeerKey)>,
    /// When the last delivery on each end is due: a connection keeps order.
    last: HashMap<(usize, PeerKey), u64>,
    queue: BinaryHeap<Reverse<(u64, u64, usize, PeerKey)>>,
    payloads: HashMap<u64, Delivery>,
    events: Vec<Vec<Event>>,
    /// Everything that happened, in order: two runs with one seed match.
    trace: Vec<(u64, usize, Event)>,
}

impl Sim {
    fn new(seed: u64) -> Sim {
        Sim {
            rng: Rng(seed),
            now: 0,
            seq: 0,
            next_key: 1,
            nodes: Vec::new(),
            disks: Vec::new(),
            disk_of: Vec::new(),
            faults: HashMap::new(),
            wants: Vec::new(),
            asked: Vec::new(),
            ends: HashMap::new(),
            last: HashMap::new(),
            queue: BinaryHeap::new(),
            payloads: HashMap::new(),
            events: Vec::new(),
            trace: Vec::new(),
        }
    }

    fn node(&mut self, id: Hash) -> usize {
        self.node_with(id, None)
    }

    fn disk(&mut self) -> usize {
        self.disks.push(Disk::default());
        self.disks.len() - 1
    }

    /// A node that caches on `disk` and keeps `memory` saved blocks in
    /// memory. It is told what the disk holds once it knows the manifest.
    fn cached(&mut self, snap: &Snapshot, disk: usize, memory: usize) -> usize {
        self.node_with(snap.id, Some((disk, memory)))
    }

    fn node_with(&mut self, id: Hash, cache: Option<(usize, usize)>) -> usize {
        let n = self.nodes.len();
        let mut peer_id = [0; 20];
        peer_id[0] = n as u8 + 1;
        let mut config = Config::new(peer_id);
        config.cache = cache.map(|(_, memory)| memory);
        self.nodes.push(Node::new(id, config));
        self.disk_of.push(cache.map(|(disk, _)| disk));
        self.wants.push(Vec::new());
        self.asked.push(false);
        self.events.push(Vec::new());
        n
    }

    /// A node with nothing, that will ask for `wants` (all blocks if `None`).
    fn reader(&mut self, snap: &Snapshot, wants: Option<Vec<u32>>) -> usize {
        let n = self.node(snap.id);
        self.wants[n] = wants.unwrap_or_else(|| (0..snap.layout.pieces).collect());
        n
    }

    /// A node with the whole snapshot.
    fn seeder(&mut self, snap: &Snapshot) -> usize {
        let n = self.node(snap.id);
        let node = &mut self.nodes[n];
        node.set_manifest(snap.encoded.clone()).unwrap();
        for (i, placed) in snap.layout.files.iter().enumerate() {
            let leaves = peerquet_core::merkle::leaves(&snap.files[&placed.path]);
            assert!(placed.blocks == 0 || node.add_leaves(i, &leaves));
        }
        for piece in 0..snap.layout.pieces {
            assert!(node.add_block(piece, Bytes::copy_from_slice(snap.block(piece))));
        }
        self.pump(n);
        n
    }

    fn connect(&mut self, a: usize, b: usize) -> (PeerKey, PeerKey) {
        let (ka, kb) = (self.next_key, self.next_key + 1);
        self.next_key += 2;
        self.ends.insert((a, ka), (b, kb));
        self.ends.insert((b, kb), (a, ka));
        self.nodes[a].peer_connected(ka, true);
        self.nodes[b].peer_connected(kb, false);
        self.pump(a);
        self.pump(b);
        (ka, kb)
    }

    /// Cuts a connection, as a network would: both ends find out.
    fn cut(&mut self, node: usize, key: PeerKey) {
        if let Some((other, other_key)) = self.ends.remove(&(node, key)) {
            self.ends.remove(&(other, other_key));
            self.nodes[node].peer_closed(key);
            self.nodes[other].peer_closed(other_key);
            self.pump(node);
            self.pump(other);
        }
    }

    fn enqueue(&mut self, to: (usize, PeerKey), delivery: Delivery) {
        let due = (self.now + 1 + self.rng.below(40)).max(self.last.get(&to).copied().unwrap_or(0));
        self.last.insert(to, due);
        self.seq += 1;
        self.payloads.insert(self.seq, delivery);
        self.queue.push(Reverse((due, self.seq, to.0, to.1)));
    }

    /// Applies a node's fault to one message it is sending.
    fn tamper(&self, node: usize, mut bytes: Vec<u8>) -> Option<Vec<u8>> {
        let Some(fault) = self.faults.get(&node) else {
            return Some(bytes);
        };
        let handshake = bytes.len() == 68 && bytes[0] == 19;
        let id = if handshake || bytes.len() < 5 {
            255
        } else {
            bytes[4]
        };
        let last = bytes.len() - 1;
        match (fault, id) {
            (Fault::CorruptBlocks, 7) | (Fault::CorruptHashes, 22) => bytes[last] ^= 1,
            (Fault::CorruptManifest, 20) if bytes[5] != 0 && bytes.len() > 100 => bytes[last] ^= 1,
            (Fault::Silent, 7 | 16 | 22 | 23) => return None,
            _ => {}
        }
        Some(bytes)
    }

    /// Carries out what a node has asked for.
    fn pump(&mut self, n: usize) {
        if !self.asked[n] && self.nodes[n].layout().is_some() {
            self.asked[n] = true;
            if let Some(disk) = self.disk_of[n] {
                let held = self.disks[disk].held.clone();
                self.nodes[n].cached(&held);
            }
            for piece in self.wants[n].clone() {
                self.nodes[n].want(piece);
            }
        }
        while let Some(output) = self.nodes[n].poll() {
            match output {
                Output::Send(key, bytes) => {
                    let Some(&to) = self.ends.get(&(n, key)) else {
                        continue;
                    };
                    let Some(bytes) = self.tamper(n, bytes) else {
                        continue;
                    };
                    // Sometimes in two parts: a stream promises no more.
                    if bytes.len() > 1 && self.rng.below(4) == 0 {
                        let cut = 1 + self.rng.below(bytes.len() as u64 - 1) as usize;
                        self.enqueue(to, Delivery::Data(bytes[..cut].to_vec()));
                        self.enqueue(to, Delivery::Data(bytes[cut..].to_vec()));
                    } else {
                        self.enqueue(to, Delivery::Data(bytes));
                    }
                }
                Output::Close(key) => {
                    if let Some(to) = self.ends.remove(&(n, key)) {
                        self.ends.remove(&to);
                        self.enqueue(to, Delivery::Closed);
                    }
                }
                Output::Load { at, span } => {
                    let disk = &self.disks[self.disk_of[n].unwrap()];
                    let BlockRef { piece, root, block } = at;
                    let data = disk.blocks.get(&(root, block)).cloned();
                    let hashes = span.and_then(|number| disk.spans.get(&(root, number)).cloned());
                    self.enqueue((n, CACHE), Delivery::Loaded(piece, data, hashes));
                }
                Output::Save { at, data, span } => {
                    let disk = &mut self.disks[self.disk_of[n].unwrap()];
                    let ok = !disk.full;
                    if ok {
                        disk.save(at.root, at.block, data);
                        if let Some((number, hashes)) = span {
                            disk.spans.insert((at.root, number), hashes);
                        }
                    }
                    self.enqueue((n, CACHE), Delivery::Saved(at.piece, ok));
                }
                Output::Event(event) => {
                    self.trace.push((self.now, n, event.clone()));
                    self.events[n].push(event);
                }
            }
        }
        // Wants are placed after the manifest arrives, which can be mid-drain.
        if !self.asked[n] && self.nodes[n].layout().is_some() {
            self.pump(n);
        }
    }

    /// Runs for `ms` of simulated time, or until `done` says so.
    fn run(&mut self, ms: u64, done: impl Fn(&Sim) -> bool) -> bool {
        let end = self.now + ms;
        let mut next_tick = self.now - self.now % 500 + 500;
        loop {
            if done(self) {
                return true;
            }
            let due = self.queue.peek().map(|Reverse(item)| item.0);
            match due {
                Some(due) if due <= next_tick => {
                    let Reverse((due, seq, n, key)) = self.queue.pop().unwrap();
                    self.now = due;
                    match self.payloads.remove(&seq).unwrap() {
                        Delivery::Data(bytes) => self.nodes[n].peer_data(key, &bytes),
                        Delivery::Closed => self.nodes[n].peer_closed(key),
                        Delivery::Loaded(piece, data, hashes) => {
                            self.nodes[n].loaded(piece, data, hashes)
                        }
                        Delivery::Saved(piece, ok) => self.nodes[n].saved(piece, ok),
                    }
                    self.pump(n);
                }
                _ => {
                    if next_tick > end {
                        return done(self);
                    }
                    self.now = next_tick;
                    next_tick += 500;
                    for n in 0..self.nodes.len() {
                        self.nodes[n].tick(self.now);
                        self.pump(n);
                    }
                }
            }
        }
    }

    fn has_all(&self, n: usize, snap: &Snapshot, pieces: impl IntoIterator<Item = u32>) -> bool {
        pieces
            .into_iter()
            .all(|p| self.nodes[n].block(p).is_some_and(|b| b == snap.block(p)))
    }

    fn complete(&self, n: usize, snap: &Snapshot) -> bool {
        self.has_all(n, snap, 0..snap.layout.pieces)
    }

    /// How many of a node's events `count` picks out.
    fn count(&self, n: usize, pick: impl Fn(&Event) -> bool) -> usize {
        self.events[n].iter().filter(|e| pick(e)).count()
    }

    /// Whether a block has reached a node since it started, from anywhere.
    fn seen(&self, n: usize, piece: u32) -> bool {
        self.events[n].iter().any(|e| {
            matches!(e, Event::Block { piece: p, .. } | Event::Loaded { piece: p } if *p == piece)
        })
    }

    fn dropped(&self, n: usize, key: PeerKey) -> bool {
        self.events[n].contains(&Event::PeerDown(key))
    }

    fn blocks_from(&self, n: usize, key: PeerKey) -> usize {
        self.events[n]
            .iter()
            .filter(|e| matches!(e, Event::Block { from: Some(k), .. } if *k == key))
            .count()
    }
}

/// Small files of awkward sizes, and one big enough for several hash spans.
fn small() -> Snapshot {
    Snapshot::new(&[
        ("a.parquet", 5 * BLOCK_SIZE + 123),
        ("dir/one-block", BLOCK_SIZE),
        ("dir/tiny", 9),
        ("dir/empty", 0),
        ("dir.x", 2 * BLOCK_SIZE),
        ("z/deep/er", 33 * BLOCK_SIZE + 1),
    ])
}

fn big() -> Snapshot {
    Snapshot::new(&[("big", 1100 * BLOCK_SIZE + 5), ("small", 3 * BLOCK_SIZE)])
}

#[test]
fn a_reader_with_only_the_id_gets_everything_from_a_seeder() {
    let snap = small();
    let mut sim = Sim::new(1);
    let seeder = sim.seeder(&snap);
    let reader = sim.reader(&snap, None);
    sim.connect(seeder, reader);
    assert!(sim.run(60_000, |s| s.complete(reader, &snap)));
    assert_eq!(sim.nodes[reader].manifest().unwrap()[..], snap.encoded[..]);
    assert_eq!(sim.nodes[reader].held_blocks(), snap.layout.pieces);
}

#[test]
fn a_big_file_arrives_through_several_hash_spans() {
    let snap = big();
    let mut sim = Sim::new(2);
    let seeder = sim.seeder(&snap);
    let reader = sim.reader(&snap, None);
    sim.connect(seeder, reader);
    assert!(sim.run(300_000, |s| s.complete(reader, &snap)));
}

#[test]
fn only_what_is_wanted_is_fetched() {
    let snap = big();
    let mut sim = Sim::new(3);
    let seeder = sim.seeder(&snap);
    let wants: Vec<u32> = (600..620).collect();
    let reader = sim.reader(&snap, Some(wants.clone()));
    sim.connect(seeder, reader);
    assert!(sim.run(60_000, |s| s.has_all(reader, &snap, wants.clone())));
    sim.run(5_000, |_| false);
    assert_eq!(sim.nodes[reader].held_blocks(), 20);
}

#[test]
fn a_reader_passes_on_what_it_has_with_the_proof_it_was_given() {
    let snap = big();
    let mut sim = Sim::new(4);
    let seeder = sim.seeder(&snap);
    // The middle node holds part of one hash span of the big file; the far
    // node knows only the middle one.
    let middle = sim.reader(&snap, Some((520..560).collect()));
    let far = sim.reader(&snap, Some(vec![525, 530, 559, 900]));
    sim.connect(seeder, middle);
    sim.connect(middle, far);
    assert!(sim.run(120_000, |s| s.has_all(far, &snap, [525, 530, 559])));
    // Block 900 is in a span the middle node never fetched: it can't come.
    sim.run(5_000, |_| false);
    assert!(sim.nodes[far].block(900).is_none());
    // Until the middle node gets it.
    sim.nodes[middle].want(900);
    sim.pump(middle);
    assert!(sim.run(120_000, |s| s.has_all(far, &snap, [900])));
}

#[test]
fn everything_spreads_down_a_chain() {
    let snap = small();
    let mut sim = Sim::new(5);
    let seeder = sim.seeder(&snap);
    let nodes: Vec<usize> = (0..4).map(|_| sim.reader(&snap, None)).collect();
    sim.connect(seeder, nodes[0]);
    for pair in nodes.windows(2) {
        sim.connect(pair[0], pair[1]);
    }
    assert!(sim.run(120_000, |s| nodes.iter().all(|n| s.complete(*n, &snap))));
}

#[test]
fn a_peer_that_sends_a_wrong_block_is_dropped() {
    for snap in [small(), big()] {
        let mut sim = Sim::new(6);
        let liar = sim.seeder(&snap);
        sim.faults.insert(liar, Fault::CorruptBlocks);
        let honest = sim.seeder(&snap);
        let reader = sim.reader(&snap, None);
        let (_, liar_key) = sim.connect(liar, reader);
        let (_, honest_key) = sim.connect(honest, reader);
        assert!(sim.run(300_000, |s| s.complete(reader, &snap)));
        assert!(sim.dropped(reader, liar_key));
        assert!(!sim.dropped(reader, honest_key));
        assert_eq!(sim.blocks_from(reader, liar_key), 0);
    }
}

#[test]
fn a_peer_that_sends_wrong_hashes_is_dropped() {
    let snap = big();
    let mut sim = Sim::new(7);
    let liar = sim.seeder(&snap);
    sim.faults.insert(liar, Fault::CorruptHashes);
    let honest = sim.seeder(&snap);
    let reader = sim.reader(&snap, None);
    let (_, liar_key) = sim.connect(liar, reader);
    sim.connect(honest, reader);
    assert!(sim.run(300_000, |s| s.complete(reader, &snap)));
    assert!(sim.dropped(reader, liar_key));
}

#[test]
fn a_peer_that_sends_a_wrong_manifest_is_dropped() {
    let snap = small();
    let mut sim = Sim::new(8);
    let liar = sim.seeder(&snap);
    sim.faults.insert(liar, Fault::CorruptManifest);
    let honest = sim.seeder(&snap);
    let reader = sim.reader(&snap, None);
    let (_, liar_key) = sim.connect(liar, reader);
    sim.run(2_000, |_| false);
    assert!(sim.dropped(reader, liar_key));
    assert!(sim.nodes[reader].layout().is_none());
    sim.connect(honest, reader);
    assert!(sim.run(60_000, |s| s.complete(reader, &snap)));
}

#[test]
fn a_peer_that_goes_quiet_is_dropped_and_its_work_given_to_another() {
    let snap = small();
    let mut sim = Sim::new(9);
    let quiet = sim.seeder(&snap);
    sim.faults.insert(quiet, Fault::Silent);
    let honest = sim.seeder(&snap);
    let reader = sim.reader(&snap, None);
    let (_, quiet_key) = sim.connect(quiet, reader);
    sim.connect(honest, reader);
    assert!(sim.run(120_000, |s| s.complete(reader, &snap)));
    assert!(sim.dropped(reader, quiet_key));
    // It took the timeout to find out, and no longer.
    assert!((15_000..20_000).contains(&sim.now), "{}", sim.now);
}

#[test]
fn a_cut_connection_costs_nothing_but_time() {
    let snap = big();
    let mut sim = Sim::new(10);
    let first = sim.seeder(&snap);
    let second = sim.seeder(&snap);
    let reader = sim.reader(&snap, None);
    let (first_key, _) = sim.connect(first, reader);
    sim.run(300_000, |s| s.nodes[reader].held_blocks() > 200);
    assert!(!sim.complete(reader, &snap));
    sim.cut(first, first_key);
    sim.run(3_000, |_| false);
    let stalled_at = sim.nodes[reader].held_blocks();
    sim.run(3_000, |_| false);
    assert_eq!(sim.nodes[reader].held_blocks(), stalled_at);
    sim.connect(second, reader);
    assert!(sim.run(300_000, |s| s.complete(reader, &snap)));
}

#[test]
fn strangers_are_turned_away() {
    let snap = small();
    let other = Snapshot::new(&[("other", 100)]);
    let mut sim = Sim::new(11);
    let seeder = sim.seeder(&snap);
    let stranger = sim.seeder(&other);
    let (key, _) = sim.connect(seeder, stranger);
    sim.run(1_000, |_| false);
    // Different snapshots: neither ever counts the other as a peer.
    assert_eq!(sim.nodes[seeder].peer_count(), 0);
    assert_eq!(sim.nodes[stranger].peer_count(), 0);
    assert!(!sim.ends.contains_key(&(seeder, key)));

    // Not BitTorrent at all.
    let reader = sim.reader(&snap, None);
    sim.nodes[reader].peer_connected(99, false);
    sim.nodes[reader].peer_data(99, b"GET / HTTP/1.1\r\n\r\n");
    let mut closed = false;
    while let Some(output) = sim.nodes[reader].poll() {
        closed |= output == Output::Close(99);
    }
    assert!(closed);
}

#[test]
fn two_nodes_that_connect_twice_keep_one_connection() {
    let snap = small();
    for (first, second) in [(true, true), (true, false), (false, true), (false, false)] {
        let mut sim = Sim::new(12);
        let seeder = sim.seeder(&snap);
        let reader = sim.reader(&snap, None);
        // Opened from either side, in either order, arriving interleaved.
        for from_seeder in [first, second] {
            if from_seeder {
                sim.connect(seeder, reader);
            } else {
                sim.connect(reader, seeder);
            }
        }
        assert!(sim.run(60_000, |s| s.complete(reader, &snap)));
        sim.run(2_000, |_| false);
        assert_eq!(sim.nodes[seeder].peer_count(), 1);
        assert_eq!(sim.nodes[reader].peer_count(), 1);
        assert_eq!(sim.ends.len(), 2);
    }
}

/// A random swarm: one seeder, readers joined to a few random others, some
/// of the readers' neighbours lying. Returns the trace.
/// A node that has fetched the whole of `snap` onto a disk, keeping four
/// blocks in memory; returns the disk.
fn filled_disk(snap: &Snapshot) -> Disk {
    let mut sim = Sim::new(21);
    let seeder = sim.seeder(snap);
    let disk = sim.disk();
    let reader = sim.cached(snap, disk, 4);
    sim.wants[reader] = (0..snap.layout.pieces).collect();
    sim.connect(reader, seeder);
    let all = snap.layout.pieces as usize;
    assert!(sim.run(60_000, |s| {
        s.count(reader, |e| matches!(e, Event::Block { .. })) == all && s.queue.is_empty()
    }));
    // Everything is held, and all but a few blocks only on the disk.
    assert_eq!(sim.nodes[reader].held_blocks() as usize, all);
    assert!(sim.nodes[reader].blocks_in_memory() <= 4);
    sim.disks.swap_remove(disk)
}

#[test]
fn a_restarted_node_reads_and_serves_what_its_cache_kept() {
    let snap = big();
    let mut sim = Sim::new(22);
    sim.disks.push(filled_disk(&snap));
    // It starts with the manifest and its disk, and no hashes in memory.
    let restarted = sim.cached(&snap, 0, 4);
    sim.nodes[restarted]
        .set_manifest(snap.encoded.clone())
        .unwrap();
    sim.wants[restarted] = (0..snap.layout.pieces).collect();
    let reader = sim.reader(&snap, None);
    sim.connect(reader, restarted);
    let all = snap.layout.pieces;
    assert!(sim.run(60_000, |s| {
        s.complete(reader, &snap) && (0..all).all(|p| s.seen(restarted, p))
    }));
    // Nothing came to it from a peer, and nothing was written again.
    assert_eq!(
        sim.count(restarted, |e| matches!(e, Event::Block { .. })),
        0
    );
    assert_eq!(sim.count(restarted, |e| matches!(e, Event::Lost { .. })), 0);
    assert!(sim.nodes[restarted].blocks_in_memory() <= 4);
}

#[test]
fn a_node_with_everything_on_disk_and_nothing_in_memory_serves_it() {
    // A seeder as the command line runs one: it wants nothing itself.
    let snap = big();
    let mut sim = Sim::new(26);
    sim.disks.push(filled_disk(&snap));
    let seeder = sim.cached(&snap, 0, 4);
    sim.nodes[seeder]
        .set_manifest(snap.encoded.clone())
        .unwrap();
    let reader = sim.reader(&snap, None);
    sim.connect(reader, seeder);
    assert!(sim.run(60_000, |s| s.complete(reader, &snap)));
    assert!(!sim.dropped(reader, 1));
    assert!(sim.nodes[seeder].blocks_in_memory() <= 4);
}

#[test]
fn a_damaged_cache_is_noticed_and_the_blocks_fetched_again() {
    let snap = big();
    let mut sim = Sim::new(23);
    let mut disk = filled_disk(&snap);
    let root = snap.layout.files[0].root.unwrap();
    // One block altered, one gone, and one run of hashes gone.
    let altered = disk.blocks.get_mut(&(root, 5)).unwrap();
    let mut bytes = altered.to_vec();
    bytes[100] ^= 1;
    *altered = bytes.into();
    disk.blocks.remove(&(root, 700));
    disk.spans.remove(&(root, 2));
    sim.disks.push(disk);
    let seeder = sim.seeder(&snap);
    let restarted = sim.cached(&snap, 0, 4);
    sim.nodes[restarted]
        .set_manifest(snap.encoded.clone())
        .unwrap();
    sim.wants[restarted] = (0..snap.layout.pieces).collect();
    sim.connect(restarted, seeder);
    let all = snap.layout.pieces;
    assert!(sim.run(60_000, |s| (0..all).all(|p| s.seen(restarted, p))));
    // The two damaged blocks are lost, and so is any block of the last run
    // that came off the disk before a peer had supplied the run's hashes.
    // Each is fetched again, and nothing else is.
    let lost = sim.count(restarted, |e| matches!(e, Event::Lost { .. }));
    let unproven = snap.layout.files[0].blocks as usize - 1024;
    assert!((3..=2 + unproven).contains(&lost), "{lost} lost");
    assert_eq!(
        sim.count(restarted, |e| matches!(e, Event::Block { .. })),
        lost
    );
    assert!(!sim.dropped(restarted, 1));
}

#[test]
fn a_cache_that_takes_nothing_costs_only_what_memory_cannot_hold() {
    let snap = big();
    let mut sim = Sim::new(24);
    let seeder = sim.seeder(&snap);
    let disk = sim.disk();
    sim.disks[disk].full = true;
    let reader = sim.cached(&snap, disk, 4);
    sim.wants[reader] = (0..snap.layout.pieces).collect();
    sim.connect(reader, seeder);
    let all = snap.layout.pieces;
    assert!(sim.run(60_000, |s| {
        (0..all).all(|p| s.seen(reader, p)) && s.queue.is_empty()
    }));
    // It claims to hold only what it can still produce.
    let node = &sim.nodes[reader];
    assert!(node.held_blocks() <= 4);
    assert_eq!(node.held_blocks() as usize, node.blocks_in_memory());
    assert!((0..all).all(|p| node.has(p) == node.block(p).is_some()));
}

#[test]
fn everything_passes_through_a_node_that_keeps_almost_nothing_in_memory() {
    let snap = big();
    let mut sim = Sim::new(25);
    let seeder = sim.seeder(&snap);
    let disk = sim.disk();
    let relay = sim.cached(&snap, disk, 2);
    sim.wants[relay] = (0..snap.layout.pieces).collect();
    let reader = sim.reader(&snap, None);
    sim.connect(relay, seeder);
    sim.connect(reader, relay);
    assert!(sim.run(120_000, |s| s.complete(reader, &snap)));
    assert_eq!(sim.blocks_from(reader, 3), snap.layout.pieces as usize);
}

fn random_swarm(seed: u64) -> Vec<(u64, usize, Event)> {
    let snap = small();
    let mut sim = Sim::new(seed);
    let seeder = sim.seeder(&snap);
    let liar = sim.seeder(&snap);
    sim.faults.insert(liar, Fault::CorruptBlocks);
    let readers: Vec<usize> = (0..6).map(|_| sim.reader(&snap, None)).collect();
    for (i, &reader) in readers.iter().enumerate() {
        // Each reader joins someone already in (so all can reach the
        // seeder), and sometimes the liar too.
        let earlier = sim.rng.below(i as u64 + 1) as usize;
        sim.connect(
            if earlier == 0 {
                seeder
            } else {
                readers[earlier - 1]
            },
            reader,
        );
        if sim.rng.below(2) == 0 {
            sim.connect(liar, reader);
        }
        if i > 1 && sim.rng.below(2) == 0 {
            let other = readers[sim.rng.below(i as u64) as usize];
            sim.connect(other, reader);
        }
    }
    assert!(
        sim.run(600_000, |s| readers.iter().all(|n| s.complete(*n, &snap))),
        "seed {seed} did not finish"
    );
    for &reader in &readers {
        assert_eq!(sim.blocks_from_any_liar(reader, liar), 0);
    }
    sim.trace
}

impl Sim {
    /// Blocks a node stored that came over a connection to `liar`.
    fn blocks_from_any_liar(&self, n: usize, liar: usize) -> usize {
        self.trace
            .iter()
            .filter(|(_, node, event)| {
                *node == n
                    && matches!(event, Event::Block { from: Some(key), .. }
                        if self.ends.get(&(n, *key)).is_some_and(|(other, _)| *other == liar))
            })
            .count()
    }
}

#[test]
fn random_swarms_finish_whatever_the_seed() {
    for seed in 100..130 {
        random_swarm(seed);
    }
}

#[test]
fn the_same_seed_gives_the_same_run() {
    assert_eq!(random_swarm(42), random_swarm(42));
    assert_ne!(random_swarm(42), random_swarm(43));
}
