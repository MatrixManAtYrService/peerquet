//! Bytes over plain HTTP range requests: the stand-in for the swarm, and
//! later the fallback beside it.
//!
//! `fetch` hands back futures tied to the JS thread, which aren't `Send`, but
//! the store's futures must be. So each request runs as its own task on the
//! page's event loop and sends its answer through a channel.

use std::ops::Range;

use bytes::Bytes;
use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::BoxFuture;
use js_sys::Uint8Array;
use peerquet_store::{RangeSource, SourceError};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::{JsFuture, spawn_local};
use web_sys::{Headers, Request, RequestInit, Response};

#[derive(Debug)]
pub struct FetchSource {
    base: String,
}

impl FetchSource {
    pub fn new(base: String) -> Self {
        Self { base }
    }
}

/// `fetch`, in a page or in a worker.
async fn fetch(request: &Request) -> Result<Response, String> {
    let global = js_sys::global();
    let promise = if let Some(window) = global.dyn_ref::<web_sys::Window>() {
        window.fetch_with_request(request)
    } else if let Some(worker) = global.dyn_ref::<web_sys::WorkerGlobalScope>() {
        worker.fetch_with_request(request)
    } else {
        return Err("no fetch here".into());
    };
    let response = JsFuture::from(promise).await.map_err(describe)?;
    response.dyn_into::<Response>().map_err(describe)
}

fn describe(e: JsValue) -> String {
    e.as_string()
        .or_else(|| js_sys::Error::from(e).message().as_string())
        .unwrap_or_else(|| "fetch failed".into())
}

fn request(url: &str, method: &str, range: Option<&Range<u64>>) -> Result<Request, String> {
    let headers = Headers::new().map_err(describe)?;
    if let Some(r) = range {
        headers
            .set("Range", &format!("bytes={}-{}", r.start, r.end - 1))
            .map_err(describe)?;
    }
    let init = RequestInit::new();
    init.set_method(method);
    init.set_headers(&headers);
    Request::new_with_str_and_init(url, &init).map_err(describe)
}

async fn len(url: String) -> Result<Option<u64>, String> {
    let response = fetch(&request(&url, "HEAD", None)?).await?;
    if response.status() == 404 {
        return Ok(None);
    }
    if !response.ok() {
        return Err(format!("{url}: HTTP {}", response.status()));
    }
    let len = response.headers().get("Content-Length").map_err(describe)?;
    len.and_then(|l| l.parse().ok())
        .map(Some)
        .ok_or_else(|| format!("{url}: no Content-Length"))
}

async fn read(url: String, range: Range<u64>) -> Result<Bytes, String> {
    let response = fetch(&request(&url, "GET", Some(&range))?).await?;
    // 200 would be the whole file: a server that ignores Range. Better to say
    // so than to quietly download everything on every read.
    if response.status() != 206 {
        return Err(format!(
            "{url}: expected a partial response (206), got HTTP {}",
            response.status()
        ));
    }
    let buffer = JsFuture::from(response.array_buffer().map_err(describe)?)
        .await
        .map_err(describe)?;
    let bytes = Uint8Array::new(&buffer).to_vec();
    if bytes.len() as u64 != range.end - range.start {
        return Err(format!(
            "{url}: asked for {} bytes, got {}",
            range.end - range.start,
            bytes.len()
        ));
    }
    Ok(bytes.into())
}

/// Runs `work` on the event loop and returns a `Send` future for its result.
fn on_event_loop<T: Send + 'static>(
    work: impl Future<Output = Result<T, String>> + 'static,
) -> BoxFuture<'static, Result<T, SourceError>> {
    let (tx, rx) = oneshot::channel();
    spawn_local(async move {
        let _ = tx.send(work.await);
    });
    async move {
        rx.await
            .map_err(|_| SourceError::from("request dropped"))?
            .map_err(SourceError::from)
    }
    .boxed()
}

impl RangeSource for FetchSource {
    fn len(&self, path: &str) -> BoxFuture<'static, Result<Option<u64>, SourceError>> {
        on_event_loop(len(format!("{}{path}", self.base)))
    }

    fn read(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> BoxFuture<'static, Result<Bytes, SourceError>> {
        on_event_loop(read(format!("{}{path}", self.base), range))
    }
}
