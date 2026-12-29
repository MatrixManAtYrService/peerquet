//! The session's link to its peers: the WebRTC and tracker work is done by
//! js/peers.js, and this file joins that to a [`Session`].

use std::sync::{Arc, Mutex};

use js_sys::{Function, Object, Reflect, Uint8Array};
use peerquet_swarm::{PeerKey, Session, Transport};
use wasm_bindgen::prelude::*;

use crate::Js;

#[wasm_bindgen(module = "/js/peers.js")]
extern "C" {
    #[wasm_bindgen(js_name = startSwarm)]
    fn start_swarm(opts: &JsValue, on: &JsValue) -> JsValue;
}

/// The object js/peers.js returns, once it has. The session is given its
/// transport before the swarm is started (the swarm's callbacks need the
/// session), so the transport finds the swarm through this.
pub type Handle = Arc<Mutex<Option<Js<JsValue>>>>;

pub struct JsTransport(Handle);

impl JsTransport {
    fn call(&self, method: &str, args: &[JsValue]) {
        if let Some(Js(handle)) = &*self.0.lock().unwrap()
            && let Ok(f) = Reflect::get(handle, &method.into())
        {
            let _ = Function::from(f).apply(handle, &args.iter().collect());
        }
    }
}

impl Transport for JsTransport {
    fn send(&mut self, peer: PeerKey, bytes: Vec<u8>) {
        self.call(
            "send",
            &[
                JsValue::from_f64(peer as f64),
                Uint8Array::from(&bytes[..]).into(),
            ],
        );
    }

    fn close(&mut self, peer: PeerKey) {
        self.call("close", &[JsValue::from_f64(peer as f64)]);
    }
}

/// A binary string, as the WebTorrent tracker protocol carries ids: one
/// character per byte.
fn binary_string(bytes: &[u8]) -> String {
    bytes.iter().map(|b| *b as char).collect()
}

/// A running swarm connection. Dropping it leaves the tracker and closes
/// every peer connection.
pub struct Swarm {
    handle: Handle,
    // The JS side calls these for as long as the swarm runs.
    _open: Closure<dyn FnMut(f64, bool)>,
    _data: Closure<dyn FnMut(f64, Uint8Array)>,
    _close: Closure<dyn FnMut(f64)>,
    _tick: Closure<dyn FnMut(f64)>,
}

impl Swarm {
    /// The transport to build the session with, and what [`Swarm::start`]
    /// needs to connect the two.
    pub fn transport() -> (JsTransport, Handle) {
        let handle = Handle::default();
        (JsTransport(handle.clone()), handle)
    }

    pub fn start(
        session: Session,
        handle: Handle,
        trackers: &[String],
        info_hash: [u8; 20],
        peer_id: [u8; 20],
        ice_servers: &JsValue,
    ) -> Swarm {
        let set = |object: &Object, key: &str, value: &JsValue| {
            Reflect::set(object, &key.into(), value).unwrap();
        };
        let opts = Object::new();
        let list: js_sys::Array = trackers.iter().map(|t| JsValue::from_str(t)).collect();
        set(&opts, "trackers", &list);
        set(&opts, "infoHash", &binary_string(&info_hash).into());
        set(&opts, "peerId", &binary_string(&peer_id).into());
        set(&opts, "iceServers", ice_servers);

        let s = session.clone();
        let open =
            Closure::new(move |key: f64, initiated: bool| s.connected(key as u64, initiated));
        let s = session.clone();
        let data = Closure::new(move |key: f64, bytes: Uint8Array| {
            s.received(key as u64, &bytes.to_vec())
        });
        let s = session.clone();
        let close = Closure::new(move |key: f64| s.closed(key as u64));
        let tick = Closure::new(move |now: f64| session.tick(now as u64));
        let on = Object::new();
        set(&on, "open", open.as_ref());
        set(&on, "data", data.as_ref());
        set(&on, "close", close.as_ref());
        set(&on, "tick", tick.as_ref());

        *handle.lock().unwrap() = Some(Js(start_swarm(&opts, &on)));
        Swarm {
            handle,
            _open: open,
            _data: data,
            _close: close,
            _tick: tick,
        }
    }

    /// `{open, connecting, tracker, trackers}` from the JS side, as JSON.
    pub fn stats(&self) -> Option<String> {
        let guard = self.handle.lock().unwrap();
        let Js(handle) = guard.as_ref()?;
        let stats = Function::from(Reflect::get(handle, &"stats".into()).ok()?)
            .call0(handle)
            .ok()?;
        js_sys::JSON::stringify(&stats).ok()?.as_string()
    }
}

impl Drop for Swarm {
    fn drop(&mut self) {
        if let Some(Js(handle)) = self.handle.lock().unwrap().take()
            && let Ok(stop) = Reflect::get(&handle, &"stop".into())
        {
            let _ = Function::from(stop).call0(&handle);
        }
    }
}
