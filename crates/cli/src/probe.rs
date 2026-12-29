//! `peerquet probe`: finds out whether a snapshot can be had from peers,
//! by trying. It joins the swarm as a browser tab does (a tracker, then
//! WebRTC, and no HTTP), waits for a peer to supply the manifest, and reads
//! a sample of blocks spread across the files, each checked against the
//! manifest like any other read.
//!
//! This is the test to run after seeding something: from another machine
//! or network if it is to say anything about readers elsewhere.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, bail};
use peerquet_core::merkle::{BLOCK_SIZE, Hash};
use peerquet_swarm::{Config, Event, Node, Session};
use tokio::sync::mpsc;

use crate::link::{self, Queue};

pub struct Options {
    pub id: Hash,
    pub trackers: Vec<String>,
    pub udp_port: u16,
    pub public: Vec<std::net::IpAddr>,
    /// How many blocks to read, spread across the snapshot.
    pub blocks: u32,
    /// How long to wait for the manifest, and then for each block.
    pub patience: Duration,
}

/// What a probe found. It is a success if `read == sampled`.
#[derive(Debug)]
pub struct Report {
    /// How long until a peer had supplied the manifest.
    pub manifest: Duration,
    pub files: usize,
    pub blocks: u32,
    /// Peers that finished a handshake while the probe ran.
    pub peers: usize,
    pub sampled: u32,
    pub read: u32,
    pub bytes: u64,
    pub elapsed: Duration,
}

pub async fn probe(options: Options) -> Result<Report> {
    let began = Instant::now();
    let mut peer_id = *b"-PQ0001-000000000000";
    getrandom::fill(&mut peer_id[8..]).map_err(|e| anyhow!("no randomness: {e}"))?;
    let node = Node::new(options.id, Config::new(peer_id));
    let link = link::Options {
        trackers: options.trackers,
        udp_port: options.udp_port,
        public: options.public,
        info_hash: node.info_hash(),
        peer_id,
        max_peers: 20,
    };
    let (transport, queue) = Queue::new();
    let session = Session::new(node, Box::new(transport));
    // The session gives up on its own after half a minute; the probe's
    // patience is the one that was asked for, so it is the one that counts.
    session.set_patience(options.patience.as_millis() as u64 + 5_000);
    let peers = Arc::new(AtomicUsize::new(0));
    let counted = peers.clone();
    session.on_event(Box::new(move |event| {
        if let Event::PeerUp(_) = event {
            counted.fetch_add(1, Ordering::Relaxed);
        }
    }));
    let (keep, chores) = mpsc::unbounded_channel();
    let failure: Arc<Mutex<Option<String>>> = Arc::default();
    let (running, failed) = (session.clone(), failure.clone());
    let task = tokio::spawn(async move {
        if let Err(e) = link::run(running, queue, link, chores).await {
            *failed.lock().unwrap() = Some(format!("{e:#}"));
        }
    });

    // Dropping `keep` has the link leave: it tells the tracker, and hangs
    // up on each peer, so that none is left holding a dead connection (one
    // that is may refuse the next probe from this address).
    let leave = |keep, task| async move {
        drop::<mpsc::UnboundedSender<link::Chore>>(keep);
        let _ = tokio::time::timeout(Duration::from_secs(3), task).await;
    };
    let ready = tokio::time::timeout(options.patience, session.ready()).await;
    let layout = match ready {
        Ok(Ok(layout)) => layout,
        Ok(Err(e)) => {
            leave(keep, task).await;
            bail!("the manifest: {e}");
        }
        Err(_) => {
            leave(keep, task).await;
            if let Some(e) = failure.lock().unwrap().take() {
                bail!("{e}");
            }
            bail!(
                "no peer supplied the manifest in {} s ({} peers connected)",
                options.patience.as_secs(),
                peers.load(Ordering::Relaxed)
            );
        }
    };
    let manifest = began.elapsed();

    // Blocks spread evenly over the whole snapshot.
    let sampled = options.blocks.min(layout.pieces);
    let (mut read, mut bytes) = (0, 0);
    for n in 0..sampled {
        let piece = (n as u64 * layout.pieces as u64 / sampled as u64) as u32;
        let Some((file, block)) = layout.locate(piece) else {
            continue;
        };
        let placed = &layout.files[file];
        let start = block as u64 * BLOCK_SIZE as u64;
        let range = start..(start + BLOCK_SIZE as u64).min(placed.length);
        let got = tokio::time::timeout(options.patience, session.read(&placed.path, range));
        if let Ok(Ok(data)) = got.await {
            read += 1;
            bytes += data.len() as u64;
        }
    }
    leave(keep, task).await;
    Ok(Report {
        manifest,
        files: layout.files.len(),
        blocks: layout.pieces,
        peers: peers.load(Ordering::Relaxed),
        sampled,
        read,
        bytes,
        elapsed: began.elapsed(),
    })
}
