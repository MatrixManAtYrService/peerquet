//! Reads through a `VerifiedSource` return the published bytes or fail;
//! they never return anything else.

use std::collections::{BTreeMap, HashMap};
use std::ops::Range;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use peerquet_core::manifest::{self, Manifest};
use peerquet_core::merkle::BLOCK_SIZE;
use peerquet_store::verified::{MANIFEST_PATH, VerifiedSource, hashes_path};
use peerquet_store::{RangeSource, SourceError};

/// Files in memory, with a log of what was read.
#[derive(Debug, Default)]
struct Mem {
    files: Mutex<HashMap<String, Vec<u8>>>,
    reads: Mutex<Vec<(String, Range<u64>)>>,
}

impl RangeSource for Mem {
    fn len(&self, path: &str) -> BoxFuture<'static, Result<Option<u64>, SourceError>> {
        let len = self.files.lock().unwrap().get(path).map(|f| f.len() as u64);
        async move { Ok(len) }.boxed()
    }
    fn read(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> BoxFuture<'static, Result<Bytes, SourceError>> {
        self.reads
            .lock()
            .unwrap()
            .push((path.to_string(), range.clone()));
        let files = self.files.lock().unwrap();
        let bytes = files
            .get(path)
            .and_then(|f| f.get(range.start as usize..range.end as usize))
            .map(<[u8]>::to_vec);
        async move { bytes.map(Bytes::from).ok_or_else(|| "no such bytes".into()) }.boxed()
    }
}

fn data(len: usize, seed: u64) -> Vec<u8> {
    let mut x = seed | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

/// Publishes `files` into a fresh `Mem` the way `peerquet manifest` lays a
/// folder out; returns it with the manifest's id.
fn publish(files: &[(&str, Vec<u8>)]) -> (Arc<Mem>, [u8; 32]) {
    let mem = Mem::default();
    let mut entries = BTreeMap::new();
    {
        let mut stored = mem.files.lock().unwrap();
        for (path, bytes) in files {
            let (entry, layer) = manifest::describe(bytes);
            if let Some(root) = &entry.root {
                stored.insert(hashes_path(root), layer);
            }
            entries.insert(path.to_string(), entry);
            stored.insert(path.to_string(), bytes.clone());
        }
        let manifest = Manifest {
            name: "test".into(),
            files: entries,
        };
        stored.insert(MANIFEST_PATH.into(), manifest.encode());
    }
    let id = Manifest::id_of(&mem.files.lock().unwrap()[MANIFEST_PATH]);
    (Arc::new(mem), id)
}

const LEN: usize = 5 * BLOCK_SIZE + 1234;

#[tokio::test]
async fn reads_return_the_published_bytes() {
    let bytes = data(LEN, 1);
    let (mem, id) = publish(&[("dir/a.bin", bytes.clone()), ("empty", vec![])]);
    let source = VerifiedSource::open(mem, id).await.unwrap();

    assert_eq!(source.len("dir/a.bin").await.unwrap(), Some(LEN as u64));
    assert_eq!(source.len("empty").await.unwrap(), Some(0));
    assert_eq!(source.len("nope").await.unwrap(), None);

    let b = BLOCK_SIZE as u64;
    for range in [
        0..1,
        0..LEN as u64,
        b - 1..b + 1,
        2 * b..3 * b,
        5 * b..LEN as u64,
        LEN as u64 - 1..LEN as u64,
        100..3 * b + 7,
    ] {
        let got = source.read("dir/a.bin", range.clone()).await.unwrap();
        assert_eq!(
            &got[..],
            &bytes[range.start as usize..range.end as usize],
            "{range:?}"
        );
    }
    assert!(source.read("dir/a.bin", 0..LEN as u64 + 1).await.is_err());
    assert!(source.read("nope", 0..1).await.is_err());
}

#[tokio::test]
async fn a_read_fetches_whole_blocks_and_the_hashes_once() {
    let (mem, id) = publish(&[("a.bin", data(LEN, 2))]);
    let source = VerifiedSource::open(mem.clone(), id).await.unwrap();
    mem.reads.lock().unwrap().clear();
    let b = BLOCK_SIZE as u64;
    source.read("a.bin", b + 5..b + 10).await.unwrap();
    source.read("a.bin", 3 * b + 5..LEN as u64).await.unwrap();
    let reads = mem.reads.lock().unwrap().clone();
    let (hashes, data): (Vec<_>, Vec<_>) = reads
        .into_iter()
        .partition(|(p, _)| p.starts_with(".peerquet/hashes/"));
    assert_eq!(hashes.len(), 1);
    assert_eq!(hashes[0].1, 0..6 * 32);
    assert_eq!(
        data,
        vec![
            ("a.bin".to_string(), b..2 * b),
            ("a.bin".to_string(), 3 * b..LEN as u64)
        ]
    );
}

#[tokio::test]
async fn a_changed_byte_fails_the_read_that_covers_it() {
    let bytes = data(LEN, 3);
    let (mem, id) = publish(&[("a.bin", bytes.clone())]);
    mem.files.lock().unwrap().get_mut("a.bin").unwrap()[2 * BLOCK_SIZE + 17] ^= 0x40;
    let source = VerifiedSource::open(mem, id).await.unwrap();
    let b = BLOCK_SIZE as u64;
    let err = source.read("a.bin", 2 * b..2 * b + 100).await.unwrap_err();
    assert!(err.to_string().contains("block 2"), "{err}");
    assert!(source.read("a.bin", 0..LEN as u64).await.is_err());
    // Blocks that weren't touched still read.
    assert_eq!(
        &source.read("a.bin", 0..2 * b).await.unwrap()[..],
        &bytes[..2 * BLOCK_SIZE]
    );
    assert_eq!(
        &source.read("a.bin", 3 * b..LEN as u64).await.unwrap()[..],
        &bytes[3 * BLOCK_SIZE..]
    );
}

#[tokio::test]
async fn the_manifest_decides_a_files_length() {
    let bytes = data(LEN, 4);
    let tail = 5 * BLOCK_SIZE as u64..LEN as u64;
    for change in [-1i64, 1] {
        let (mem, id) = publish(&[("a.bin", bytes.clone())]);
        mem.files
            .lock()
            .unwrap()
            .get_mut("a.bin")
            .unwrap()
            .resize((LEN as i64 + change) as usize, 0);
        let source = VerifiedSource::open(mem, id).await.unwrap();
        assert_eq!(source.len("a.bin").await.unwrap(), Some(LEN as u64));
        let last = source.read("a.bin", tail.clone()).await;
        if change < 0 {
            // A source holding a shorter file can't supply the last block.
            assert!(last.is_err());
        } else {
            // One holding a longer file is never asked for the extra bytes.
            assert_eq!(&last.unwrap()[..], &bytes[5 * BLOCK_SIZE..]);
        }
    }
}

#[tokio::test]
async fn changed_hashes_fail_every_read_of_that_file() {
    let bytes = data(LEN, 5);
    let (mem, id) = publish(&[("a.bin", bytes.clone()), ("b.bin", data(LEN, 6))]);
    let root = manifest::describe(&bytes).0.root.unwrap();
    mem.files
        .lock()
        .unwrap()
        .get_mut(&hashes_path(&root))
        .unwrap()[33] ^= 1;
    let source = VerifiedSource::open(mem, id).await.unwrap();
    let err = source.read("a.bin", 0..10).await.unwrap_err();
    assert!(err.to_string().contains("don't match"), "{err}");
    assert!(source.read("b.bin", 0..10).await.is_ok());
}

#[tokio::test]
async fn a_manifest_that_is_not_the_one_asked_for_is_refused() {
    let (mem, id) = publish(&[("a.bin", data(LEN, 7))]);
    let (other, _) = publish(&[("a.bin", data(LEN, 8))]);
    let swapped = other.files.lock().unwrap()[MANIFEST_PATH].clone();
    mem.files
        .lock()
        .unwrap()
        .insert(MANIFEST_PATH.into(), swapped);
    let err = VerifiedSource::open(mem, id).await.unwrap_err();
    assert!(err.to_string().contains("not the one asked for"), "{err}");
}

#[tokio::test]
async fn a_failed_hash_fetch_is_retried() {
    let bytes = data(LEN, 9);
    let (mem, id) = publish(&[("a.bin", bytes.clone())]);
    let path = hashes_path(&manifest::describe(&bytes).0.root.unwrap());
    let layer = mem.files.lock().unwrap().remove(&path).unwrap();
    let source = VerifiedSource::open(mem.clone(), id).await.unwrap();
    assert!(source.read("a.bin", 0..10).await.is_err());
    mem.files.lock().unwrap().insert(path, layer);
    assert!(source.read("a.bin", 0..10).await.is_ok());
}
