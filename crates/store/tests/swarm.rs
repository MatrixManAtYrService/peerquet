//! DataFusion on one node reading a Parquet file that only another node can
//! reach: the first node reads it over (pretend) HTTP and shares what it
//! read; the second knows nothing but the snapshot's id and a connection to
//! the first.

use std::collections::{HashMap, VecDeque};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::prelude::*;
use futures::FutureExt;
use futures::future::BoxFuture;
use peerquet_core::manifest::{Manifest, describe};
use peerquet_core::merkle::Hash;
use peerquet_store::fallback::FallbackSource;
use peerquet_store::swarm::SwarmSource;
use peerquet_store::verified::{MANIFEST_PATH, VerifiedSource, hashes_path};
use peerquet_store::{RangeSource, RangeStore, SourceError};
use peerquet_swarm::{BlockRef, Cache, Config, Event, Node, PeerKey, Session, Transport};

/// A published folder in memory, counting the reads made of it.
#[derive(Debug, Default)]
struct Mem {
    files: HashMap<String, Bytes>,
    reads: AtomicUsize,
    /// The host has gone away: every read fails.
    down: AtomicBool,
}

impl RangeSource for Mem {
    fn len(&self, path: &str) -> BoxFuture<'static, Result<Option<u64>, SourceError>> {
        let len = self.files.get(path).map(|f| f.len() as u64);
        async move { Ok(len) }.boxed()
    }
    fn read(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> BoxFuture<'static, Result<Bytes, SourceError>> {
        if self.down.load(Ordering::Relaxed) {
            return async { Err("the host is down".into()) }.boxed();
        }
        self.reads.fetch_add(1, Ordering::Relaxed);
        let bytes = self.files[path].slice(range.start as usize..range.end as usize);
        async move { Ok(bytes) }.boxed()
    }
}

fn parquet_file() -> Bytes {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(20_000))
        .build();
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, schema.clone(), Some(props)).unwrap();
    for start in (0..400_000i64).step_by(20_000) {
        let ids: Vec<i64> = (start..start + 20_000).collect();
        let vs: Vec<i64> = ids
            .iter()
            .map(|i| (i.wrapping_mul(0x9E3779B97F4A7C15u64 as i64) >> 20) % 1000)
            .collect();
        let columns: Vec<Arc<dyn datafusion::arrow::array::Array>> = vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(vs)),
        ];
        writer
            .write(&RecordBatch::try_new(schema.clone(), columns).unwrap())
            .unwrap();
    }
    writer.close().unwrap();
    out.into()
}

fn published() -> (Arc<Mem>, Hash) {
    let file = parquet_file();
    let (entry, leaves) = describe(&file);
    let mut mem = Mem::default();
    mem.files
        .insert(hashes_path(&entry.root.unwrap()), leaves.into());
    mem.files.insert("t.parquet".into(), file);
    let manifest = Manifest {
        name: "test".into(),
        files: [("t.parquet".to_string(), entry)].into(),
    };
    let encoded = manifest.encode();
    let id = Manifest::id_of(&encoded);
    mem.files.insert(MANIFEST_PATH.into(), encoded.into());
    (Arc::new(mem), id)
}

/// What one session sent, waiting to be handed to the other.
type Wire = Arc<Mutex<VecDeque<(usize, Option<Vec<u8>>)>>>;

struct Pipe {
    wire: Wire,
    to: usize,
}

impl Transport for Pipe {
    fn send(&mut self, _: PeerKey, bytes: Vec<u8>) {
        self.wire.lock().unwrap().push_back((self.to, Some(bytes)));
    }
    fn close(&mut self, _: PeerKey) {
        self.wire.lock().unwrap().push_back((self.to, None));
    }
}

/// A cache in memory. Its answers wait in `answers` until the task that
/// carries messages delivers them, as a real one's arrive later.
#[derive(Default)]
struct Shelf {
    blocks: HashMap<(Hash, u32), Bytes>,
    spans: HashMap<(Hash, u32), Vec<Hash>>,
    answers: VecDeque<Answer>,
    loads: usize,
}

enum Answer {
    Loaded(u32, Option<Bytes>, Option<Vec<Hash>>),
    Saved(u32),
}

struct ShelfCache(Arc<Mutex<Shelf>>);

impl Cache for ShelfCache {
    fn load(&mut self, at: BlockRef, span: Option<u32>) {
        let mut shelf = self.0.lock().unwrap();
        let data = shelf.blocks.get(&(at.root, at.block)).cloned();
        let hashes = span.and_then(|n| shelf.spans.get(&(at.root, n)).cloned());
        shelf.loads += 1;
        shelf
            .answers
            .push_back(Answer::Loaded(at.piece, data, hashes));
    }
    fn save(&mut self, at: BlockRef, data: Bytes, span: Option<(u32, Vec<Hash>)>) {
        let mut shelf = self.0.lock().unwrap();
        shelf.blocks.insert((at.root, at.block), data);
        if let Some((number, hashes)) = span {
            shelf.spans.insert((at.root, number), hashes);
        }
        shelf.answers.push_back(Answer::Saved(at.piece));
    }
}

/// Two sessions joined by one connection, and a task that carries their
/// messages and moves their clocks (10 ms a turn).
fn pair(id: Hash) -> (Session, Session) {
    pair_with(id, None)
}

/// As [`pair`]; the first session keeps its blocks on `shelf`, and only two
/// of them in memory.
fn pair_with(id: Hash, shelf: Option<Arc<Mutex<Shelf>>>) -> (Session, Session) {
    let wire = Wire::default();
    let session = |n: u8| {
        let to = 1 - n as usize;
        let pipe = Box::new(Pipe {
            wire: wire.clone(),
            to,
        });
        let mut config = Config::new([n + 1; 20]);
        match shelf.clone().filter(|_| n == 0) {
            Some(shelf) => {
                config.cache = Some(2);
                Session::with_cache(Node::new(id, config), pipe, Box::new(ShelfCache(shelf)))
            }
            None => Session::new(Node::new(id, config), pipe),
        }
    };
    let sessions = [session(0), session(1)];
    sessions[0].connected(1, true);
    sessions[1].connected(1, false);
    let carried = sessions.clone();
    tokio::spawn(async move {
        let mut now = 0;
        loop {
            loop {
                let next = wire.lock().unwrap().pop_front();
                match next {
                    Some((to, Some(bytes))) => carried[to].received(1, &bytes),
                    Some((to, None)) => carried[to].closed(1),
                    None => break,
                }
            }
            while let Some(shelf) = &shelf {
                let next = shelf.lock().unwrap().answers.pop_front();
                match next {
                    Some(Answer::Loaded(piece, data, hashes)) => {
                        carried[0].loaded(piece, data, hashes)
                    }
                    Some(Answer::Saved(piece)) => carried[0].saved(piece, true),
                    None => break,
                }
            }
            now += 10;
            carried.iter().for_each(|s| s.tick(now));
            tokio::task::yield_now().await;
        }
    });
    let [a, b] = sessions;
    (a, b)
}

async fn context(source: SwarmSource) -> SessionContext {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let url = url::Url::parse("peerquet://data").unwrap();
    ctx.register_object_store(&url, Arc::new(RangeStore::new(Arc::new(source))));
    ctx.register_parquet("t", "peerquet://data/t.parquet", Default::default())
        .await
        .unwrap();
    ctx
}

async fn run(ctx: &SessionContext, sql: &str) -> Result<String, String> {
    let batches = ctx
        .sql(sql)
        .await
        .map_err(|e| e.to_string())?
        .collect()
        .await
        .map_err(|e| e.to_string())?;
    Ok(pretty_format_batches(&batches).unwrap().to_string())
}

const EVERYTHING: &str = "select count(*) n, sum(v) s, min(id) lo, max(id) hi from t";
const A_SLICE: &str = "select count(*) n, sum(v) s from t where id between 100000 and 100999";

#[tokio::test]
async fn a_query_is_answered_from_what_a_peer_read_over_http() {
    let (mem, id) = published();
    let (first, second) = pair(id);
    let http = Arc::new(VerifiedSource::open(mem.clone(), id).await.unwrap());
    let with_http = context(SwarmSource::with_http(first.clone(), http).unwrap()).await;
    let everything = run(&with_http, EVERYTHING).await.unwrap();
    let a_slice = run(&with_http, A_SLICE).await.unwrap();

    // Asked again, the first node reads nothing more: it kept its blocks.
    let reads = mem.reads.load(Ordering::Relaxed);
    assert_eq!(run(&with_http, EVERYTHING).await.unwrap(), everything);
    assert_eq!(mem.reads.load(Ordering::Relaxed), reads);

    // The second node has no HTTP source, only the first node.
    let from_peers = Arc::new(Mutex::new(0usize));
    let count = from_peers.clone();
    second.on_event(Box::new(move |event| {
        if matches!(event, Event::Block { from: Some(_), .. }) {
            *count.lock().unwrap() += 1;
        }
    }));
    let layout = second.ready().await.unwrap();
    assert_eq!(layout.files[0].path, "t.parquet");
    let peers_only = context(SwarmSource::new(second.clone())).await;
    assert_eq!(run(&peers_only, A_SLICE).await.unwrap(), a_slice);
    let for_the_slice = *from_peers.lock().unwrap();
    assert!(for_the_slice > 0 && (for_the_slice as u32) < layout.pieces / 4);
    assert_eq!(run(&peers_only, EVERYTHING).await.unwrap(), everything);
    assert!(*from_peers.lock().unwrap() > for_the_slice);
    assert_eq!(mem.reads.load(Ordering::Relaxed), reads);
}

#[tokio::test]
async fn a_read_no_peer_can_supply_fails_instead_of_hanging() {
    let (mem, id) = published();
    let (first, second) = pair(id);
    let http = Arc::new(VerifiedSource::open(mem, id).await.unwrap());
    // The first node knows the manifest but has read no blocks.
    let _with_http = SwarmSource::with_http(first, http).unwrap();
    second.set_patience(2_000);
    second.ready().await.unwrap();
    let error = second.read("t.parquet", 0..10).await.unwrap_err();
    assert!(
        error.contains("t.parquet") && error.contains("1 connected peers"),
        "{error}"
    );
}

#[tokio::test]
async fn opening_fails_when_no_peer_has_the_manifest() {
    let (_, id) = published();
    let (_first, second) = pair(id);
    second.set_patience(2_000);
    let error = second.ready().await.unwrap_err();
    assert!(error.contains("manifest"), "{error}");
}

#[tokio::test]
async fn when_http_fails_a_read_goes_to_peers() {
    let (mem, id) = published();
    let (first, second) = pair(id);
    let http = Arc::new(VerifiedSource::open(mem.clone(), id).await.unwrap());
    let encoded = http.encoded().clone();
    let with_http = context(SwarmSource::with_http(first, http).unwrap()).await;
    let everything = run(&with_http, EVERYTHING).await.unwrap();

    // The second node has the manifest and a host that answers nothing.
    let (dead, _) = published();
    dead.down.store(true, Ordering::Relaxed);
    let http = Arc::new(VerifiedSource::with_manifest(dead.clone(), id, encoded).unwrap());
    let falling_back = context(SwarmSource::with_http(second.clone(), http).unwrap()).await;
    assert_eq!(run(&falling_back, EVERYTHING).await.unwrap(), everything);
    assert_eq!(dead.reads.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn when_http_and_peers_both_fail_the_error_names_both() {
    let (mem, id) = published();
    let (_first, second) = pair(id);
    let encoded = mem.files[MANIFEST_PATH].clone();
    mem.down.store(true, Ordering::Relaxed);
    let http = Arc::new(VerifiedSource::with_manifest(mem, id, encoded).unwrap());
    let source = SwarmSource::with_http(second.clone(), http).unwrap();
    second.set_patience(1_000);
    let error = source
        .read("t.parquet", 0..10)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("connected peers") && error.contains("the host is down"),
        "{error}"
    );
}

#[tokio::test]
async fn blocks_pushed_out_of_memory_are_read_back_from_the_cache() {
    let (mem, id) = published();
    let shelf: Arc<Mutex<Shelf>> = Arc::default();
    let (first, second) = pair_with(id, Some(shelf.clone()));
    let http = Arc::new(VerifiedSource::open(mem.clone(), id).await.unwrap());
    let with_http = context(SwarmSource::with_http(first.clone(), http).unwrap()).await;
    let everything = run(&with_http, EVERYTHING).await.unwrap();
    let layout = first.layout().unwrap();
    // Let the saves land; then all but a couple of blocks are only cached.
    while first.with(|node| node.blocks_in_memory()) > 2 {
        tokio::task::yield_now().await;
    }
    assert_eq!(first.with(|node| node.held_blocks()), layout.pieces);
    assert_eq!(shelf.lock().unwrap().blocks.len() as u32, layout.pieces);

    // The same query again: no HTTP, everything from the cache.
    let reads = mem.reads.load(Ordering::Relaxed);
    assert_eq!(run(&with_http, EVERYTHING).await.unwrap(), everything);
    assert_eq!(mem.reads.load(Ordering::Relaxed), reads);
    assert!(shelf.lock().unwrap().loads > 0);

    // A block the cache has lost is fetched over HTTP again, not waited for.
    shelf
        .lock()
        .unwrap()
        .blocks
        .retain(|(_, block), _| *block != 7);
    while first.with(|node| node.block(layout.files[0].first + 7).is_some()) {
        // Push block 7 out of memory by reading others back in.
        run(&with_http, A_SLICE).await.unwrap();
        first.read("t.parquet", 0..40_000).await.unwrap();
    }
    assert_eq!(run(&with_http, EVERYTHING).await.unwrap(), everything);
    assert!(mem.reads.load(Ordering::Relaxed) > reads);
    let reads = mem.reads.load(Ordering::Relaxed);

    // And a peer is served from the cache too.
    second.ready().await.unwrap();
    let peers_only = context(SwarmSource::new(second)).await;
    assert_eq!(run(&peers_only, EVERYTHING).await.unwrap(), everything);
    assert_eq!(mem.reads.load(Ordering::Relaxed), reads);
}

#[tokio::test]
async fn a_dead_mirror_is_passed_over_and_not_asked_again() {
    let (dead, id) = published();
    let (alive, _) = published();
    dead.down.store(true, Ordering::Relaxed);
    let mirrors = Arc::new(FallbackSource::new(vec![dead.clone(), alive.clone()]));
    let http = VerifiedSource::open(mirrors.clone(), id).await.unwrap();
    assert!(alive.reads.load(Ordering::Relaxed) > 0);

    // The dead one comes back; the one that works is still the one used.
    dead.down.store(false, Ordering::Relaxed);
    http.read("t.parquet", 0..100).await.unwrap();
    assert_eq!(dead.reads.load(Ordering::Relaxed), 0);

    // Until that one fails in its turn.
    alive.down.store(true, Ordering::Relaxed);
    http.read("t.parquet", 100_000..100_100).await.unwrap();
    assert!(dead.reads.load(Ordering::Relaxed) > 0);

    dead.down.store(true, Ordering::Relaxed);
    let error = mirrors.read("t.parquet", 0..10).await.unwrap_err();
    assert_eq!(error.to_string().matches("the host is down").count(), 2);
}
