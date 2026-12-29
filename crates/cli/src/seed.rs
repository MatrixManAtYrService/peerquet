//! `peerquet seed <dir>`: serves a published folder to peers, straight from
//! the files. It is an ordinary node whose "cache" is the folder itself:
//! every block is held, none is in memory until a peer asks, and each is
//! checked against the manifest as it is read, so a file that has changed
//! since `peerquet manifest` is never served.

use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, anyhow};
use bytes::Bytes;
use peerquet_core::manifest::{Layout, Manifest};
use peerquet_core::merkle::{self, BLOCK_SIZE, Hash, Tree};
use peerquet_store::verified::{MANIFEST_PATH, hashes_path};
use peerquet_swarm::{BlockRef, Cache, Config, Event, Node, Session, span_len};
use tokio::sync::mpsc;

use crate::link::{self, Chore};

/// How many blocks read from disk stay in memory (16 MiB).
const MEMORY: usize = 1024;
/// How many files' hash trees stay in memory.
const TREES: usize = 32;

struct Stored {
    path: String,
    length: u64,
    /// The height of its hash tree, and how many hashes make a span.
    height: u32,
    span: u32,
}

struct Folder {
    dir: PathBuf,
    /// For each root, a file with those contents.
    files: HashMap<Hash, Stored>,
    trees: Mutex<Vec<(Hash, Arc<Tree>)>>,
}

impl Folder {
    fn block(&self, root: &Hash, block: u32) -> Option<Bytes> {
        let stored = self.files.get(root)?;
        let start = block as u64 * BLOCK_SIZE as u64;
        let len = (stored.length.checked_sub(start)?).min(BLOCK_SIZE as u64) as usize;
        let mut file = File::open(self.dir.join(&stored.path)).ok()?;
        file.seek(SeekFrom::Start(start)).ok()?;
        let mut data = vec![0; len];
        file.read_exact(&mut data).ok()?;
        Some(data.into())
    }

    /// A file's hash tree, from the leaf hashes `peerquet manifest` wrote.
    fn tree(&self, root: &Hash) -> Option<Arc<Tree>> {
        let mut trees = self.trees.lock().unwrap();
        if let Some(at) = trees.iter().position(|(r, _)| r == root) {
            let found = trees.remove(at);
            trees.push(found.clone());
            return Some(found.1);
        }
        let bytes = std::fs::read(self.dir.join(hashes_path(root))).ok()?;
        let tree = Arc::new(Tree::new(bytes.as_chunks::<32>().0).filter(|t| t.root() == *root)?);
        if trees.len() >= TREES {
            trees.remove(0);
        }
        trees.push((*root, tree.clone()));
        Some(tree)
    }

    fn span(&self, root: &Hash, number: u32) -> Option<Vec<Hash>> {
        let stored = self.files.get(root)?;
        self.tree(root)?.span(
            number * stored.span,
            stored.span,
            merkle::proof_layers(stored.height),
        )
    }
}

/// Reads are done off the link's task and answered back on it.
struct FolderCache {
    folder: Arc<Folder>,
    session: Arc<Mutex<Option<Session>>>,
    chores: mpsc::UnboundedSender<Chore>,
}

impl Cache for FolderCache {
    fn load(&mut self, at: BlockRef, span: Option<u32>) {
        let (folder, session, chores) = (
            self.folder.clone(),
            self.session.clone(),
            self.chores.clone(),
        );
        tokio::task::spawn_blocking(move || {
            let data = folder.block(&at.root, at.block);
            let hashes = span.and_then(|number| folder.span(&at.root, number));
            let _ = chores.send(Box::new(move || {
                let session = session.lock().unwrap().clone();
                if let Some(session) = session {
                    session.loaded(at.piece, data, hashes);
                }
            }));
        });
    }

    fn save(&mut self, _: BlockRef, _: Bytes, _: Option<(u32, Vec<Hash>)>) {
        // A seeder asks for nothing, so has nothing new to keep.
    }
}

pub struct Options {
    pub dir: PathBuf,
    pub trackers: Vec<String>,
    pub udp_port: u16,
    pub public: Vec<std::net::IpAddr>,
    pub max_peers: usize,
}

/// A seeder ready to run: its session (to watch it by) and the task to run.
pub struct Seeder {
    pub id: Hash,
    pub session: Session,
    pub blocks: u32,
    run: std::pin::Pin<Box<dyn Future<Output = Result<()>> + Send>>,
}

impl Seeder {
    pub async fn run(self) -> Result<()> {
        self.run.await
    }
}

fn read(dir: &Path, path: &str) -> Result<Vec<u8>> {
    let path = dir.join(path);
    std::fs::read(&path)
        .with_context(|| format!("{}: run `peerquet manifest` first", path.display()))
}

pub fn seeder(options: Options) -> Result<Seeder> {
    let encoded = read(&options.dir, MANIFEST_PATH)?;
    let id = Manifest::id_of(&encoded);
    let manifest = Manifest::decode(&encoded).map_err(|e| anyhow!("the manifest: {e}"))?;
    let layout = Layout::new(&manifest).ok_or_else(|| anyhow!("too many blocks to number"))?;
    let mut files = HashMap::new();
    let mut held = HashMap::new();
    for placed in &layout.files {
        if let Some(root) = placed.root {
            let stored = Stored {
                path: placed.path.clone(),
                length: placed.length,
                height: placed.height(),
                span: span_len(placed),
            };
            files.insert(root, stored);
            held.insert(root, vec![0xff; (placed.blocks as usize).div_ceil(8)]);
        }
    }
    let folder = Arc::new(Folder {
        dir: options.dir.clone(),
        files,
        trees: Mutex::default(),
    });

    let mut peer_id = *b"-PQ0001-000000000000";
    getrandom::fill(&mut peer_id[8..]).map_err(|e| anyhow!("no randomness: {e}"))?;
    let mut config = Config::new(peer_id);
    config.cache = Some(MEMORY);
    let node = Node::new(id, config);
    let info_hash = node.info_hash();
    let (transport, queue) = link::Queue::new();
    let (chore_tx, chore_rx) = mpsc::unbounded_channel();
    let slot: Arc<Mutex<Option<Session>>> = Arc::default();
    let cache = FolderCache {
        folder,
        session: slot.clone(),
        chores: chore_tx,
    };
    let session = Session::with_cache(node, Box::new(transport), Box::new(cache));
    *slot.lock().unwrap() = Some(session.clone());
    session
        .set_manifest(encoded)
        .map_err(|e| anyhow!("the manifest: {e}"))?;
    session.cached(&held);

    let link = link::Options {
        trackers: options.trackers,
        udp_port: options.udp_port,
        public: options.public,
        info_hash,
        peer_id,
        max_peers: options.max_peers,
    };
    Ok(Seeder {
        id,
        blocks: layout.pieces,
        run: Box::pin(link::run(session.clone(), queue, link, chore_rx)),
        session,
    })
}

/// Runs a seeder, printing a line as peers come and go.
pub async fn seed(options: Options) -> Result<()> {
    let seeder = seeder(options)?;
    println!(
        "seeding {} ({} blocks)",
        peerquet_store::verified::hex(&seeder.id),
        seeder.blocks
    );
    let counts = Arc::new(Mutex::new((0usize, 0u64, 0u64)));
    seeder.session.on_event(Box::new(move |event| {
        let mut counts = counts.lock().unwrap();
        let (peers, served, lost) = &mut *counts;
        match event {
            Event::PeerUp(_) => *peers += 1,
            Event::PeerDown(_) => *peers -= 1,
            Event::Served { .. } => return *served += 1,
            Event::Lost { piece } => {
                *lost += 1;
                return eprintln!(
                    "block {piece} no longer matches the manifest and will not be served"
                );
            }
            _ => return,
        }
        println!("{peers} peers; {served} blocks sent");
    }));
    seeder.run().await
}
