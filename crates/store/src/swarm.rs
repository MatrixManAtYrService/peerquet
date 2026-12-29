//! A [`RangeSource`] over the peer swarm.
//!
//! Reads are answered from blocks the session already holds when it holds
//! them all. Otherwise they go to the HTTP source if there is one, and to
//! peers if there isn't or if it fails. Whatever HTTP supplies is handed to
//! the session, so it is held for the next read and served to peers that ask
//! for it.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::{BoxFuture, FutureExt};
use peerquet_core::merkle::BLOCK_SIZE;
use peerquet_swarm::Session;

use crate::verified::VerifiedSource;
use crate::{RangeSource, SourceError};

#[derive(Debug)]
pub struct SwarmSource {
    session: Session,
    http: Option<Arc<VerifiedSource>>,
}

impl SwarmSource {
    /// Reads from peers only. The session must know the manifest already
    /// (see [`Session::ready`]).
    pub fn new(session: Session) -> Self {
        SwarmSource {
            session,
            http: None,
        }
    }

    /// Reads over HTTP, sharing what it fetches with peers. Gives the
    /// session the manifest the HTTP source was opened with.
    pub fn with_http(session: Session, http: Arc<VerifiedSource>) -> Result<Self, SourceError> {
        session.set_manifest(http.encoded().to_vec())?;
        Ok(SwarmSource {
            session,
            http: Some(http),
        })
    }
}

impl RangeSource for SwarmSource {
    fn len(&self, path: &str) -> BoxFuture<'static, Result<Option<u64>, SourceError>> {
        let layout = self.session.layout();
        let path = path.to_string();
        async move {
            let layout = layout.ok_or("the manifest is not known yet")?;
            Ok(layout.file(&path).map(|i| layout.files[i].length))
        }
        .boxed()
    }

    fn read(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> BoxFuture<'static, Result<Bytes, SourceError>> {
        let session = self.session.clone();
        let http = self.http.clone();
        let held = session.holds(path, &range);
        let path = path.to_string();
        async move {
            let Some(http) = http else {
                return Ok(session.read(&path, range).await?);
            };
            // Held, unless the cache turns out to have lost some of it.
            if held && let Some(bytes) = session.read_held(&path, range.clone()).await? {
                return Ok(bytes);
            }
            let length = http.manifest().files.get(&path).map(|f| f.length);
            let length = length.ok_or_else(|| format!("{path} is not in the manifest"))?;
            if range.start >= range.end || range.end > length {
                return Err("a read outside the file".into());
            }
            // Whole blocks, so each can be kept and passed on.
            let block = BLOCK_SIZE as u64;
            let first = range.start / block;
            let aligned = first * block..(range.end.div_ceil(block) * block).min(length);
            let (leaves, data) =
                futures::join!(http.file_leaves(&path), http.read(&path, aligned.clone()));
            let (leaves, data) = match (leaves, data) {
                (Ok(leaves), Ok(data)) => (leaves, data),
                // The host is down, or wrong: peers may still have it.
                (Err(http), _) | (_, Err(http)) => {
                    return session
                        .read(&path, range)
                        .await
                        .map_err(|peers| format!("{peers}; and over HTTP: {http}").into());
                }
            };
            session.add(&path, &leaves, first as u32, &data);
            let start = (range.start - aligned.start) as usize;
            Ok(data.slice(start..start + (range.end - range.start) as usize))
        }
        .boxed()
    }
}
