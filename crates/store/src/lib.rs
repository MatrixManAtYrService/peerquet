//! A read-only [`ObjectStore`] over anything that can answer "how long is
//! this file" and "give me these bytes of it": an HTTP server today, the peer
//! swarm later. Query engines read through it; every read is reported to an
//! observer as a path and a byte range, which is what a page needs to show
//! what a query touched.

pub mod fallback;
pub mod swarm;
pub mod verified;

use std::collections::HashMap;
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use futures::stream::{self, BoxStream, StreamExt};
use object_store::ObjectStoreExt;
use object_store::path::Path;
use object_store::{
    Attributes, CopyOptions, Error, GetOptions, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, Result,
};

pub type SourceError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// Where the bytes come from. The futures are `'static` and `Send` so a
/// browser implementation can hand the work to the page's event loop.
pub trait RangeSource: fmt::Debug + Send + Sync + 'static {
    /// The file's length, or `None` if there is no such file.
    fn len(&self, path: &str) -> BoxFuture<'static, std::result::Result<Option<u64>, SourceError>>;
    /// Exactly the bytes of `range`, which lies within the file.
    fn read(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> BoxFuture<'static, std::result::Result<Bytes, SourceError>>;
}

/// One read a query engine made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadEvent {
    pub path: String,
    pub range: Range<u64>,
    /// The whole file's length.
    pub file_len: u64,
}

pub type Observer = Arc<dyn Fn(&ReadEvent) + Send + Sync>;

pub struct RangeStore {
    source: Arc<dyn RangeSource>,
    observer: Option<Observer>,
    lens: Mutex<HashMap<String, u64>>,
}

impl RangeStore {
    pub fn new(source: Arc<dyn RangeSource>) -> Self {
        Self {
            source,
            observer: None,
            lens: Mutex::default(),
        }
    }

    pub fn with_observer(mut self, observer: Observer) -> Self {
        self.observer = Some(observer);
        self
    }

    /// A file's length, asked of the source once and remembered: files here
    /// never change under a name.
    async fn len(&self, location: &Path) -> Result<u64> {
        let path = location.as_ref();
        if let Some(len) = self.lens.lock().unwrap().get(path) {
            return Ok(*len);
        }
        match self.source.len(path).await {
            Ok(Some(len)) => {
                self.lens.lock().unwrap().insert(path.to_string(), len);
                Ok(len)
            }
            Ok(None) => Err(Error::NotFound {
                path: path.to_string(),
                source: "no such file".into(),
            }),
            Err(source) => Err(Error::Generic {
                store: "peerquet",
                source,
            }),
        }
    }

    fn meta(location: &Path, size: u64) -> ObjectMeta {
        ObjectMeta {
            location: location.clone(),
            last_modified: DateTime::<Utc>::UNIX_EPOCH,
            size,
            e_tag: None,
            version: None,
        }
    }

    fn read_only<T>() -> Result<T> {
        Err(Error::NotSupported {
            source: "this store is read-only".into(),
        })
    }
}

impl fmt::Debug for RangeStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RangeStore")
            .field("source", &self.source)
            .finish()
    }
}

impl fmt::Display for RangeStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RangeStore({:?})", self.source)
    }
}

/// Reads asked for together are merged into one when no more than this lies
/// between them: two blocks. (The usual default is a mebibyte, which suits
/// a server that is slow to answer and turns "these few pages" into most of
/// a file. Here a read is paid for by the block, wherever it comes from.)
const MERGE_GAP: u64 = 32 * 1024;

#[async_trait]
impl ObjectStore for RangeStore {
    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let mut order: Vec<usize> = (0..ranges.len()).collect();
        order.sort_by_key(|i| ranges[*i].start);
        let mut merged: Vec<Range<u64>> = Vec::new();
        for i in &order {
            let range = &ranges[*i];
            match merged.last_mut() {
                Some(last) if range.start <= last.end + MERGE_GAP => {
                    last.end = last.end.max(range.end)
                }
                _ => merged.push(range.clone()),
            }
        }
        let fetched = futures::future::try_join_all(
            merged
                .iter()
                .map(|range| self.get_range(location, range.clone())),
        )
        .await?;
        Ok(ranges
            .iter()
            .map(|range| {
                let at = merged.partition_point(|m| m.end < range.end);
                let at = at.min(merged.len() - 1);
                let offset = (range.start - merged[at].start) as usize;
                fetched[at].slice(offset..offset + (range.end - range.start) as usize)
            })
            .collect())
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let len = self.len(location).await?;
        let meta = Self::meta(location, len);
        let range = match &options.range {
            Some(r) => r.as_range(len).map_err(|e| Error::Generic {
                store: "peerquet",
                source: Box::new(e),
            })?,
            None => 0..len,
        };
        let bytes = if options.head || range.is_empty() {
            Bytes::new()
        } else {
            if let Some(observer) = &self.observer {
                observer(&ReadEvent {
                    path: location.to_string(),
                    range: range.clone(),
                    file_len: len,
                });
            }
            self.source
                .read(location.as_ref(), range.clone())
                .await
                .map_err(|source| Error::Generic {
                    store: "peerquet",
                    source,
                })?
        };
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(bytes) }).boxed()),
            meta,
            range,
            attributes: Attributes::default(),
            extensions: Default::default(),
        })
    }

    // Nothing here lists: a query names its files.
    fn list(&self, _prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        stream::empty().boxed()
    }

    async fn list_with_delimiter(&self, _prefix: Option<&Path>) -> Result<ListResult> {
        Ok(ListResult {
            common_prefixes: vec![],
            objects: vec![],
            extensions: Default::default(),
        })
    }

    async fn put_opts(&self, _: &Path, _: PutPayload, _: PutOptions) -> Result<PutResult> {
        Self::read_only()
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Self::read_only()
    }

    fn delete_stream(
        &self,
        _: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        stream::once(async { Self::read_only() }).boxed()
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> {
        Self::read_only()
    }
}
