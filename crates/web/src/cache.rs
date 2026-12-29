//! The session's lasting block store: IndexedDB, through js/cache.js. This
//! file joins that to a [`Session`].

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use js_sys::{Array, Function, Object, Promise, Reflect, Uint8Array};
use peerquet_core::merkle::Hash;
use peerquet_swarm::{BlockRef, Cache, Session};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;

use crate::Js;

#[wasm_bindgen(module = "/js/cache.js")]
extern "C" {
    #[wasm_bindgen(js_name = openCache, catch)]
    async fn open_cache(name: &str, on: &JsValue) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(js_name = clearCache, catch)]
    pub async fn clear_cache(name: &str) -> Result<JsValue, JsValue>;
}

/// The cache's answers need the session, which is built after the cache is
/// opened (it may hold the manifest the session starts from).
type Slot = Arc<Mutex<Option<Session>>>;

fn hashes_of(bytes: &[u8]) -> Option<Vec<Hash>> {
    bytes
        .len()
        .is_multiple_of(32)
        .then(|| bytes.chunks(32).map(|h| h.try_into().unwrap()).collect())
}

/// A root, then a number: the key of a block or a hash span.
fn key(root: &Hash, number: u32) -> JsValue {
    let mut key = [0; 36];
    key[..32].copy_from_slice(root);
    key[32..].copy_from_slice(&number.to_be_bytes());
    Uint8Array::from(&key[..]).into()
}

/// An open cache. Dropping it closes the database once pending saves are in.
pub struct Store {
    handle: Js<JsValue>,
    slot: Slot,
    _loaded: Closure<dyn FnMut(u32, JsValue, JsValue)>,
    _saved: Closure<dyn FnMut(u32, bool)>,
}

impl Store {
    pub async fn open(name: &str) -> Result<Store, JsValue> {
        let slot = Slot::default();
        let with = |slot: &Slot, f: &dyn Fn(&Session)| {
            // Not while holding the slot: the session may call back here.
            let session = slot.lock().unwrap().clone();
            if let Some(session) = session {
                f(&session);
            }
        };
        let bytes = |value: JsValue| {
            value
                .dyn_into::<Uint8Array>()
                .ok()
                .map(|array| array.to_vec())
        };
        let s = slot.clone();
        let loaded = Closure::new(move |piece: u32, data: JsValue, hashes: JsValue| {
            let data = bytes(data).map(Bytes::from);
            let hashes = bytes(hashes).and_then(|h| hashes_of(&h));
            with(&s, &|session| {
                session.loaded(piece, data.clone(), hashes.clone())
            });
        });
        let s = slot.clone();
        let saved = Closure::new(move |piece: u32, ok: bool| {
            with(&s, &|session| session.saved(piece, ok));
        });
        let on = Object::new();
        Reflect::set(&on, &"loaded".into(), loaded.as_ref())?;
        Reflect::set(&on, &"saved".into(), saved.as_ref())?;
        let handle = open_cache(name, &on).await?;
        Ok(Store {
            handle: Js(handle),
            slot,
            _loaded: loaded,
            _saved: saved,
        })
    }

    /// From here on the cache's answers go to this session.
    pub fn attach(&self, session: &Session) {
        *self.slot.lock().unwrap() = Some(session.clone());
    }

    /// The half to build the session with.
    pub fn cache(&self) -> Box<dyn Cache> {
        Box::new(JsCache(Js(self.handle.0.clone())))
    }

    async fn call(&self, method: &str, args: &[JsValue]) -> Result<JsValue, JsValue> {
        let promise = call(&self.handle.0, method, args)?;
        JsFuture::from(Promise::from(promise)).await
    }

    /// The manifest stored under this id, if any. Not yet checked.
    pub async fn manifest(&self, id: &Hash) -> Option<Vec<u8>> {
        let found = self
            .call("manifest", &[Uint8Array::from(&id[..]).into()])
            .await;
        Some(found.ok()?.dyn_into::<Uint8Array>().ok()?.to_vec())
    }

    pub async fn put_manifest(&self, id: &Hash, encoded: &[u8]) {
        let args = [
            Uint8Array::from(&id[..]).into(),
            Uint8Array::from(encoded).into(),
        ];
        let _ = self.call("putManifest", &args).await;
    }

    /// Which blocks the cache believes it has, by file root.
    pub async fn held(&self) -> HashMap<Hash, Vec<u8>> {
        let mut held = HashMap::new();
        let Ok(found) = self.call("held", &[]).await else {
            return held;
        };
        let pair = Array::from(&found);
        let (roots, bitmaps) = (Array::from(&pair.get(0)), Array::from(&pair.get(1)));
        for (root, bits) in roots.iter().zip(bitmaps.iter()) {
            let root = Uint8Array::from(root).to_vec();
            if let Ok(root) = Hash::try_from(&root[..]) {
                held.insert(root, Uint8Array::from(bits).to_vec());
            }
        }
        held
    }

    /// `(used, quota)` in bytes for this origin, as the browser estimates.
    pub async fn usage(&self) -> Option<(f64, f64)> {
        let pair = Array::from(&self.call("usage", &[]).await.ok()?);
        Some((pair.get(0).as_f64()?, pair.get(1).as_f64()?))
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        *self.slot.lock().unwrap() = None;
        let _ = call(&self.handle.0, "close", &[]);
    }
}

fn call(handle: &JsValue, method: &str, args: &[JsValue]) -> Result<JsValue, JsValue> {
    let f = Function::from(Reflect::get(handle, &method.into())?);
    f.apply(handle, &args.iter().collect())
}

struct JsCache(Js<JsValue>);

impl Cache for JsCache {
    fn load(&mut self, at: BlockRef, span: Option<u32>) {
        let span = span.map_or(JsValue::UNDEFINED, |number| key(&at.root, number));
        let args = [at.piece.into(), key(&at.root, at.block), span];
        let _ = call(&self.0.0, "load", &args);
    }

    fn save(&mut self, at: BlockRef, data: Bytes, span: Option<(u32, Vec<Hash>)>) {
        let (span, hashes) = match span {
            Some((number, hashes)) => (
                key(&at.root, number),
                Uint8Array::from(&hashes.concat()[..]).into(),
            ),
            None => (JsValue::UNDEFINED, JsValue::UNDEFINED),
        };
        let args = [
            at.piece.into(),
            key(&at.root, at.block),
            at.block.into(),
            Uint8Array::from(&data[..]).into(),
            span,
            hashes,
        ];
        let _ = call(&self.0.0, "save", &args);
    }
}
