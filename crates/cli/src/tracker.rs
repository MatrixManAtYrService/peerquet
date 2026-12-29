//! A tracker: how browsers that want the same snapshot find each other.
//!
//! It speaks the WebTorrent tracker protocol (JSON over a WebSocket), so
//! other WebTorrent trackers can stand in for it. A peer announces the
//! snapshot it wants with a handful of WebRTC offers; the tracker passes
//! each offer to a different peer in that swarm; a peer that takes one up
//! sends back an answer, which the tracker passes to the offer's maker.
//! From there the two talk directly and the tracker is out of it. It never
//! sees data and keeps nothing once a socket closes.
//!
//! ```text
//! -> {"action":"announce","info_hash":H,"peer_id":P,"numwant":5,
//!     "offers":[{"offer_id":O,"offer":{"type":"offer","sdp":...}}, ...]}
//! <- {"action":"announce","info_hash":H,"interval":120,"complete":0,"incomplete":3}
//!        to other peers:
//! <- {"action":"announce","info_hash":H,"peer_id":P,"offer_id":O,"offer":{...}}
//!        and from one of them:
//! -> {"action":"announce","info_hash":H,"peer_id":Q,"to_peer_id":P,"offer_id":O,
//!     "answer":{"type":"answer","sdp":...}}
//!        which reaches P as:
//! <- {"action":"announce","info_hash":H,"peer_id":Q,"offer_id":O,"answer":{...}}
//! ```
//!
//! `info_hash` and `peer_id` are opaque strings here (WebTorrent sends 20
//! bytes as 20 characters).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::State;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::response::Response;
use axum::routing::any;
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};

/// How often peers are asked to announce again, in seconds.
const INTERVAL: u64 = 120;
/// Offers passed on per announce, whatever the peer sends.
const MAX_OFFERS: usize = 10;

#[derive(Default)]
struct Tracker {
    /// By info hash, then peer id: where to send that peer's messages.
    swarms: Mutex<HashMap<String, HashMap<String, UnboundedSender<String>>>>,
    /// Rotates which peers get offers.
    turn: AtomicUsize,
}

/// The tracker as a route, to mount wherever.
pub fn router() -> Router {
    Router::new()
        .route("/", any(upgrade))
        .with_state(Arc::new(Tracker::default()))
}

async fn upgrade(State(tracker): State<Arc<Tracker>>, ws: WebSocketUpgrade) -> Response {
    ws.max_message_size(256 << 10)
        .on_upgrade(move |socket| serve(tracker, socket))
}

async fn serve(tracker: Arc<Tracker>, socket: WebSocket) {
    let (mut sink, mut stream) = socket.split();
    let (tx, mut rx) = unbounded_channel::<String>();
    let writer = tokio::spawn(async move {
        while let Some(text) = rx.recv().await {
            if sink.send(Message::Text(text.into())).await.is_err() {
                break;
            }
        }
    });
    // The swarms this socket has joined, to leave them when it closes.
    let mut joined: HashSet<(String, String)> = HashSet::new();
    while let Some(Ok(message)) = stream.next().await {
        let Message::Text(text) = message else {
            continue;
        };
        let Ok(message) = serde_json::from_str::<Value>(&text) else {
            continue;
        };
        tracker.announce(&message, &tx, &mut joined);
    }
    let mut swarms = tracker.swarms.lock().unwrap();
    for (info_hash, peer_id) in joined {
        tracker.leave(&mut swarms, &info_hash, &peer_id, &tx);
    }
    writer.abort();
}

impl Tracker {
    fn leave(
        &self,
        swarms: &mut HashMap<String, HashMap<String, UnboundedSender<String>>>,
        info_hash: &str,
        peer_id: &str,
        tx: &UnboundedSender<String>,
    ) {
        if let Some(swarm) = swarms.get_mut(info_hash) {
            // Only its own entry: another socket may have taken the id over.
            if swarm.get(peer_id).is_some_and(|t| t.same_channel(tx)) {
                swarm.remove(peer_id);
            }
            if swarm.is_empty() {
                swarms.remove(info_hash);
            }
        }
    }

    fn announce(
        &self,
        message: &Value,
        tx: &UnboundedSender<String>,
        joined: &mut HashSet<(String, String)>,
    ) {
        let text = |key: &str| message.get(key).and_then(Value::as_str);
        if std::env::var_os("PEERQUET_TRACE").is_some() {
            // One line per message, for working out why peers don't meet.
            let hex = |key: &str| -> String {
                let bytes = text(key).unwrap_or("").chars().map(|c| c as u32);
                bytes.map(|b| format!("{b:02x}")).collect()
            };
            eprintln!(
                "tracker: {} swarm {} peer {} event {} offers {} answer-to {} keys {:?}",
                text("action").unwrap_or("?"),
                hex("info_hash"),
                hex("peer_id"),
                text("event").unwrap_or("-"),
                message
                    .get("offers")
                    .and_then(Value::as_array)
                    .map_or(0, Vec::len),
                if message.get("answer").is_some() {
                    hex("to_peer_id")
                } else {
                    "-".into()
                },
                message.as_object().map(|o| o.keys().collect::<Vec<_>>()),
            );
        }
        let (Some("announce"), Some(info_hash), Some(peer_id)) =
            (text("action"), text("info_hash"), text("peer_id"))
        else {
            return;
        };
        let mut swarms = self.swarms.lock().unwrap();
        if text("event") == Some("stopped") {
            self.leave(&mut swarms, info_hash, peer_id, tx);
            joined.remove(&(info_hash.to_string(), peer_id.to_string()));
            return;
        }
        let swarm = swarms.entry(info_hash.to_string()).or_default();
        swarm.insert(peer_id.to_string(), tx.clone());
        joined.insert((info_hash.to_string(), peer_id.to_string()));

        if let (Some(answer), Some(to)) = (message.get("answer"), text("to_peer_id")) {
            if let Some(maker) = swarm.get(to) {
                let _ = maker.send(
                    json!({
                        "action": "announce",
                        "info_hash": info_hash,
                        "peer_id": peer_id,
                        "offer_id": message.get("offer_id"),
                        "answer": answer,
                    })
                    .to_string(),
                );
            }
            return;
        }

        let _ = tx.send(
            json!({
                "action": "announce",
                "info_hash": info_hash,
                "interval": INTERVAL,
                "complete": 0,
                "incomplete": swarm.len(),
            })
            .to_string(),
        );
        let Some(offers) = message.get("offers").and_then(Value::as_array) else {
            return;
        };
        // One offer each to as many other peers as there are offers,
        // starting from a different peer each time.
        let others: Vec<&UnboundedSender<String>> = swarm
            .iter()
            .filter(|(id, _)| id.as_str() != peer_id)
            .map(|(_, tx)| tx)
            .collect();
        if others.is_empty() {
            return;
        }
        let start = self.turn.fetch_add(1, Ordering::Relaxed);
        for (i, offer) in offers.iter().take(MAX_OFFERS.min(others.len())).enumerate() {
            let _ = others[(start + i) % others.len()].send(
                json!({
                    "action": "announce",
                    "info_hash": info_hash,
                    "peer_id": peer_id,
                    "offer_id": offer.get("offer_id"),
                    "offer": offer.get("offer"),
                })
                .to_string(),
            );
        }
    }
}
