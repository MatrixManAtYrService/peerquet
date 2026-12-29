//! Several sources that hold the same files (mirrors), read as one: each
//! read goes to the source that last worked, and on to the others in turn
//! when it fails.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use futures::future::{BoxFuture, FutureExt};

use crate::{RangeSource, SourceError};

#[derive(Debug)]
pub struct FallbackSource {
    sources: Arc<Vec<Arc<dyn RangeSource>>>,
    /// The source that last answered.
    preferred: Arc<AtomicUsize>,
}

impl FallbackSource {
    /// `sources` must not be empty.
    pub fn new(sources: Vec<Arc<dyn RangeSource>>) -> Self {
        assert!(!sources.is_empty());
        FallbackSource {
            sources: Arc::new(sources),
            preferred: Arc::default(),
        }
    }

    /// The order to try the sources in.
    fn order(&self) -> impl Iterator<Item = usize> + use<> {
        let (first, count) = (self.preferred.load(Ordering::Relaxed), self.sources.len());
        (0..count).map(move |i| (first + i) % count)
    }
}

impl RangeSource for FallbackSource {
    fn len(&self, path: &str) -> BoxFuture<'static, Result<Option<u64>, SourceError>> {
        let (sources, preferred, order) =
            (self.sources.clone(), self.preferred.clone(), self.order());
        let path = path.to_string();
        async move {
            let (mut errors, mut missing) = (Vec::new(), false);
            for i in order {
                match sources[i].len(&path).await {
                    Ok(Some(len)) => {
                        preferred.store(i, Ordering::Relaxed);
                        return Ok(Some(len));
                    }
                    Ok(None) => missing = true,
                    Err(e) => errors.push(e.to_string()),
                }
            }
            if missing {
                Ok(None)
            } else {
                Err(errors.join("; ").into())
            }
        }
        .boxed()
    }

    fn read(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> BoxFuture<'static, Result<Bytes, SourceError>> {
        let (sources, preferred, order) =
            (self.sources.clone(), self.preferred.clone(), self.order());
        let path = path.to_string();
        async move {
            let mut errors = Vec::new();
            for i in order {
                match sources[i].read(&path, range.clone()).await {
                    Ok(bytes) => {
                        preferred.store(i, Ordering::Relaxed);
                        return Ok(bytes);
                    }
                    Err(e) => errors.push(e.to_string()),
                }
            }
            Err(errors.join("; ").into())
        }
        .boxed()
    }
}
