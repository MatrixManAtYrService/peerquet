//! A seeder and a reader that know only a tracker's address and the
//! snapshot's id, finding each other and talking WebRTC over loopback UDP.

use std::fs;
use std::path::PathBuf;
use std::time::Duration;

use peerquet_cli::link::{self, Queue};
use peerquet_cli::publish::publish;
use peerquet_cli::seed::{Options, seeder};
use peerquet_core::merkle::Hash;
use peerquet_swarm::{Config, Node, Session};
use tokio::sync::mpsc;

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("peerquet-test-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(dir.join("sub")).unwrap();
    dir
}

fn noise(len: usize, mut seed: u64) -> Vec<u8> {
    (0..len)
        .map(|_| {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (seed >> 33) as u8
        })
        .collect()
}

async fn tracker() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/tracker", listener.local_addr().unwrap());
    let app = axum::Router::new().nest("/tracker", peerquet_cli::tracker::router());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    url
}

async fn within<F: Future>(f: F) -> Result<F::Output, tokio::time::error::Elapsed> {
    tokio::time::timeout(Duration::from_secs(30), f).await
}

/// A reader with nothing but the id and the tracker.
fn reader(id: Hash, tracker: &str, n: u8) -> Session {
    let peer_id = [n; 20];
    let node = Node::new(id, Config::new(peer_id));
    let options = link::Options {
        trackers: vec![tracker.to_string()],
        udp_port: 0,
        public: vec![],
        info_hash: node.info_hash(),
        peer_id,
        max_peers: 10,
    };
    let (transport, queue) = Queue::new();
    let session = Session::new(node, Box::new(transport));
    let (keep, chores) = mpsc::unbounded_channel();
    let running = session.clone();
    tokio::spawn(async move {
        let _keep = keep;
        link::run(running, queue, options, chores).await.unwrap();
    });
    session
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reader_gets_a_folder_from_a_seeder_it_found_through_a_tracker() {
    let dir = scratch("seed");
    // One file of several hash spans, one small, one that will be altered.
    let big = noise(9_000_000, 1);
    let small = noise(40_000, 2);
    fs::write(dir.join("big.bin"), &big).unwrap();
    fs::write(dir.join("sub/small.bin"), &small).unwrap();
    fs::write(dir.join("stale.bin"), noise(50_000, 3)).unwrap();
    let published = publish(&dir, None).unwrap();
    // Changed after it was described: the seeder must not pass it on.
    fs::write(dir.join("stale.bin"), noise(50_000, 4)).unwrap();

    let tracker = tracker().await;
    let seeding = seeder(Options {
        dir: dir.clone(),
        trackers: vec![tracker.clone()],
        udp_port: 0,
        public: vec![],
        max_peers: 10,
    })
    .unwrap();
    assert_eq!(seeding.id, published.id);
    let watched = seeding.session.clone();
    tokio::spawn(seeding.run());

    let reader = reader(published.id, &tracker, 7);
    let layout = within(reader.ready()).await.expect("no manifest").unwrap();
    assert_eq!(layout.files.len(), 3);

    let got = within(reader.read("sub/small.bin", 0..small.len() as u64));
    assert_eq!(got.await.expect("too slow").unwrap(), small);
    // Across a span boundary of the big file, and its ragged end.
    for range in [8_380_000..8_400_000u64, 8_990_000..9_000_000, 0..1_000_000] {
        let got = within(reader.read("big.bin", range.clone()));
        let (start, end) = (range.start as usize, range.end as usize);
        assert_eq!(got.await.expect("too slow").unwrap()[..], big[start..end]);
    }
    // The seeder kept almost none of it in memory.
    assert!(watched.with(|node| node.blocks_in_memory()) <= 1024);

    // A probe of the same swarm finds everything but the altered file.
    let probing = |blocks| peerquet_cli::probe::Options {
        id: published.id,
        trackers: vec![tracker.clone()],
        udp_port: 0,
        public: vec![],
        blocks,
        patience: Duration::from_secs(5),
    };
    let report = peerquet_cli::probe::probe(probing(6)).await.unwrap();
    assert_eq!((report.files, report.sampled), (3, 6));
    assert!(report.peers >= 1);
    // Six evenly spaced blocks all fall in the big file.
    assert_eq!(report.read, 6);
    let report = peerquet_cli::probe::probe(probing(u32::MAX)).await.unwrap();
    assert_eq!(report.sampled, report.blocks);
    // The altered file's four blocks are the ones that can't be had.
    assert_eq!(report.read, report.blocks - 4);

    reader.set_patience(3_000);
    let stale = within(reader.read("stale.bin", 0..10)).await.unwrap();
    assert!(stale.unwrap_err().contains("stale.bin"));
    fs::remove_dir_all(&dir).unwrap();
}
