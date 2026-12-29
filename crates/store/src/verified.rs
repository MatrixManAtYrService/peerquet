//! A [`RangeSource`] that trusts nothing it is handed. Given a manifest id,
//! it fetches the manifest and checks it against the id; every file's
//! length then comes from the manifest, and every block read is checked
//! against the file's merkle root before a byte of it is passed on.
//!
//! The layout it reads, relative to the source underneath:
//!
//! ```text
//! .peerquet/manifest             the manifest (see peerquet_core::manifest)
//! .peerquet/hashes/<root hex>    a file's leaf layer: the hash of each block
//! <path>                         the files themselves
//! ```

use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::future::{BoxFuture, FutureExt, Shared};
use peerquet_core::manifest::Manifest;
use peerquet_core::merkle::{self, BLOCK_SIZE, Hash};

use crate::{RangeSource, SourceError};

pub const MANIFEST_PATH: &str = ".peerquet/manifest";

pub fn hashes_path(root: &Hash) -> String {
    format!(".peerquet/hashes/{}", hex(root))
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

pub fn parse_id(text: &str) -> Option<Hash> {
    let text = text.trim();
    if text.len() != 64 || !text.is_ascii() {
        return None;
    }
    let mut id = [0; 32];
    for (i, byte) in id.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[2 * i..2 * i + 2], 16).ok()?;
    }
    Some(id)
}

/// A manifest larger than this is refused before it is downloaded.
const MAX_MANIFEST: u64 = 64 << 20;

type Leaves = Shared<BoxFuture<'static, Result<Arc<Vec<Hash>>, String>>>;

#[derive(Debug)]
pub struct VerifiedSource {
    inner: Arc<dyn RangeSource>,
    manifest: Arc<Manifest>,
    encoded: Bytes,
    /// Each file's checked leaf layer, fetched on its first read and shared
    /// by reads that arrive while it is on its way.
    leaves: Mutex<HashMap<Hash, Leaves>>,
}

impl VerifiedSource {
    /// Fetches the manifest named by `id` from `inner` and checks it.
    pub async fn open(inner: Arc<dyn RangeSource>, id: Hash) -> Result<Self, SourceError> {
        let len = inner.len(MANIFEST_PATH).await?.ok_or("no manifest here")?;
        if len > MAX_MANIFEST {
            return Err(format!("the manifest is {len} bytes, more than this reads").into());
        }
        let encoded = inner.read(MANIFEST_PATH, 0..len).await?;
        Self::with_manifest(inner, id, encoded)
    }

    /// As [`open`](Self::open), with the manifest already in hand (from a
    /// cache, say). It is checked against the id all the same.
    pub fn with_manifest(
        inner: Arc<dyn RangeSource>,
        id: Hash,
        encoded: Bytes,
    ) -> Result<Self, SourceError> {
        if Manifest::id_of(&encoded) != id {
            return Err("the manifest here is not the one asked for".into());
        }
        let manifest = Manifest::decode(&encoded)?;
        Ok(Self {
            inner,
            manifest: Arc::new(manifest),
            encoded,
            leaves: Mutex::default(),
        })
    }

    pub fn manifest(&self) -> &Arc<Manifest> {
        &self.manifest
    }

    /// The manifest's bytes, as checked against the id.
    pub fn encoded(&self) -> &Bytes {
        &self.encoded
    }

    /// A file's checked block hashes, fetched if they haven't been.
    pub fn file_leaves(
        &self,
        path: &str,
    ) -> BoxFuture<'static, Result<Arc<Vec<Hash>>, SourceError>> {
        let leaves = self
            .manifest
            .files
            .get(path)
            .and_then(|f| Some(self.leaves(f.root?, f.length)));
        async move {
            match leaves {
                Some(leaves) => Ok(leaves.await?),
                None => Err("no such file, or an empty one".into()),
            }
        }
        .boxed()
    }

    fn leaves(&self, root: Hash, length: u64) -> Leaves {
        let mut cache = self.leaves.lock().unwrap();
        if let Some(pending) = cache.get(&root) {
            // A fetch that failed is tried again rather than remembered.
            if !matches!(pending.peek(), Some(Err(_))) {
                return pending.clone();
            }
        }
        let inner = self.inner.clone();
        let fetch = async move {
            let layer_len = length.div_ceil(BLOCK_SIZE as u64) * 32;
            let layer = inner
                .read(&hashes_path(&root), 0..layer_len)
                .await
                .map_err(|e| e.to_string())?;
            merkle::check_leaf_layer(&layer, length, &root)
                .map(Arc::new)
                .ok_or_else(|| format!("the hashes for {} don't match its root", hex(&root)))
        }
        .boxed()
        .shared();
        cache.insert(root, fetch.clone());
        fetch
    }
}

impl RangeSource for VerifiedSource {
    fn len(&self, path: &str) -> BoxFuture<'static, Result<Option<u64>, SourceError>> {
        let len = self.manifest.files.get(path).map(|f| f.length);
        async move { Ok(len) }.boxed()
    }

    fn read(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> BoxFuture<'static, Result<Bytes, SourceError>> {
        let Some(file) = self.manifest.files.get(path).cloned() else {
            let path = path.to_string();
            return async move { Err(format!("{path} is not in the manifest").into()) }.boxed();
        };
        if range.start >= range.end || range.end > file.length {
            return async move { Err("a read outside the file".into()) }.boxed();
        }
        let root = file.root.expect("a file with bytes has a root");
        let leaves = self.leaves(root, file.length);
        // Whole blocks: a hash vouches for a block, not for part of one.
        let block = BLOCK_SIZE as u64;
        let first = range.start / block;
        let aligned = first * block..(range.end.div_ceil(block) * block).min(file.length);
        let fetch = self.inner.read(path, aligned.clone());
        let path = path.to_string();
        async move {
            let (leaves, data) = futures::join!(leaves, fetch);
            let (leaves, data) = (leaves?, data?);
            if data.len() as u64 != aligned.end - aligned.start {
                return Err(
                    format!("{path}: the source returned the wrong number of bytes").into(),
                );
            }
            for (i, chunk) in data.chunks(BLOCK_SIZE).enumerate() {
                if !merkle::check_block(chunk, &leaves[first as usize + i]) {
                    return Err(format!(
                        "{path}: block {} failed its hash check",
                        first as usize + i
                    )
                    .into());
                }
            }
            let start = (range.start - aligned.start) as usize;
            Ok(data.slice(start..start + (range.end - range.start) as usize))
        }
        .boxed()
    }
}
