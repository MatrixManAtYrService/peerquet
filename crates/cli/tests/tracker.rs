//! The tracker, spoken to as browsers speak to it: over real WebSockets.

use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn tracker() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/tracker", listener.local_addr().unwrap());
    let app = axum::Router::new().nest("/tracker", peerquet_cli::tracker::router());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    url
}

async fn say(socket: &mut Socket, message: Value) {
    socket
        .send(Message::Text(message.to_string().into()))
        .await
        .unwrap();
}

async fn hear(socket: &mut Socket) -> Value {
    let wait = tokio::time::timeout(std::time::Duration::from_secs(5), socket.next());
    match wait.await.expect("the tracker said nothing") {
        Some(Ok(Message::Text(text))) => serde_json::from_str(&text).unwrap(),
        other => panic!("unexpected: {other:?}"),
    }
}

fn announce(swarm: &str, peer: &str, offers: &[&str]) -> Value {
    let offers: Vec<Value> = offers
        .iter()
        .map(
            |id| json!({"offer_id": id, "offer": {"type": "offer", "sdp": format!("sdp of {id}")}}),
        )
        .collect();
    json!({"action": "announce", "info_hash": swarm, "peer_id": peer, "numwant": offers.len(), "offers": offers})
}

#[tokio::test]
async fn offers_reach_other_peers_and_answers_come_back() {
    let url = tracker().await;
    let (mut alice, _) = connect_async(&url).await.unwrap();
    let (mut bob, _) = connect_async(&url).await.unwrap();
    let (mut carol, _) = connect_async(&url).await.unwrap();

    // Alone in the swarm, Alice's offers go nowhere.
    say(&mut alice, announce("swarm", "alice", &["a1", "a2"])).await;
    let reply = hear(&mut alice).await;
    assert_eq!(reply["interval"], 120);
    assert_eq!(reply["incomplete"], 1);

    // Carol is in a different swarm and must hear nothing of this one.
    say(&mut carol, announce("other", "carol", &[])).await;
    assert_eq!(hear(&mut carol).await["incomplete"], 1);

    // Bob joins with two offers; Alice is the only other peer, so gets one.
    say(&mut bob, announce("swarm", "bob", &["b1", "b2"])).await;
    assert_eq!(hear(&mut bob).await["incomplete"], 2);
    let offer = hear(&mut alice).await;
    assert_eq!(offer["peer_id"], "bob");
    assert_eq!(offer["offer_id"], "b1");
    assert_eq!(offer["offer"]["sdp"], "sdp of b1");

    // Alice answers; only Bob hears it, and not as an echo to Alice.
    say(
        &mut alice,
        json!({"action": "announce", "info_hash": "swarm", "peer_id": "alice", "to_peer_id": "bob",
               "offer_id": "b1", "answer": {"type": "answer", "sdp": "alice's answer"}}),
    )
    .await;
    let answer = hear(&mut bob).await;
    assert_eq!(answer["peer_id"], "alice");
    assert_eq!(answer["offer_id"], "b1");
    assert_eq!(answer["answer"]["sdp"], "alice's answer");

    // When Bob's socket closes he is forgotten: Alice is alone again.
    drop(bob);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    say(&mut alice, announce("swarm", "alice", &["a3"])).await;
    assert_eq!(hear(&mut alice).await["incomplete"], 1);

    // Carol heard nothing in all that time.
    say(&mut carol, announce("other", "carol", &[])).await;
    assert_eq!(hear(&mut carol).await["interval"], 120);
}

#[tokio::test]
async fn nonsense_is_ignored() {
    let url = tracker().await;
    let (mut peer, _) = connect_async(&url).await.unwrap();
    for junk in [
        "",
        "not json",
        "[]",
        r#"{"action":"scrape"}"#,
        r#"{"action":"announce"}"#,
    ] {
        peer.send(Message::Text(junk.into())).await.unwrap();
    }
    say(&mut peer, announce("swarm", "p", &[])).await;
    assert_eq!(hear(&mut peer).await["incomplete"], 1);
}
