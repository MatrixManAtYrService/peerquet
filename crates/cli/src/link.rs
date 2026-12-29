//! A [`Session`]'s link to its peers outside a browser: what js/peers.js
//! does in one, done here with str0m (WebRTC as a state machine) over UDP
//! sockets, and a WebSocket to each tracker.
//!
//! One task owns everything. It carries datagrams between the sockets and
//! the connection each belongs to, hands the session what arrives on data
//! channels, sends what the session wants sent, and keeps the trackers told.
//! Offers and answers carry all their candidates (no trickling), as the
//! browser side's do.

use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket as StdUdpSocket};
use std::sync::{Arc, Mutex, Once};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use futures::{SinkExt, StreamExt};
use peerquet_swarm::{PeerKey, Session, Transport};
use serde_json::{Value, json};
use str0m::change::{SdpAnswer, SdpOffer, SdpPendingOffer};
use str0m::channel::ChannelId;
use str0m::net::{Protocol, Receive};
use str0m::{Candidate, Event, IceConnectionState, Input, Output, Rtc};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

/// Offers made per announce.
const OFFERS: usize = 3;
/// An offer nobody answers, or a connection that never opens, is abandoned
/// after this.
const OFFER_LIFE: Duration = Duration::from_secs(30);
/// Below this many peers, announce more often.
const FEW_PEERS: usize = 3;
const EAGER_INTERVAL: Duration = Duration::from_secs(15);
/// The largest message put on a data channel; the far end reads a stream.
/// How long a closed connection is kept to finish saying so.
const CLOSE_LIFE: Duration = Duration::from_secs(2);
/// How long leaving may take.
const LEAVE_LIFE: Duration = Duration::from_millis(500);
const CHUNK: usize = 64 * 1024;

#[derive(Debug, Clone)]
pub struct Options {
    /// Trackers' `ws:` or `wss:` URLs.
    pub trackers: Vec<String>,
    /// The UDP port to listen on (0: any).
    pub udp_port: u16,
    /// Addresses this machine is reachable at that it can't see for itself
    /// (the public side of a port forward).
    pub public: Vec<IpAddr>,
    pub info_hash: [u8; 20],
    pub peer_id: [u8; 20],
    pub max_peers: usize,
}

/// What a session sends, queued for the task that owns the connections.
enum Outgoing {
    Send(PeerKey, Vec<u8>),
    Close(PeerKey),
}

type Outbox = Arc<Mutex<VecDeque<Outgoing>>>;

/// The transport to build the session with; give its other half to [`run`].
pub struct Queue(Outbox);

pub struct QueueTransport(Outbox);

impl Queue {
    pub fn new() -> (QueueTransport, Queue) {
        let outbox = Outbox::default();
        (QueueTransport(outbox.clone()), Queue(outbox))
    }
}

impl Transport for QueueTransport {
    fn send(&mut self, peer: PeerKey, bytes: Vec<u8>) {
        self.0
            .lock()
            .unwrap()
            .push_back(Outgoing::Send(peer, bytes));
    }
    fn close(&mut self, peer: PeerKey) {
        self.0.lock().unwrap().push_back(Outgoing::Close(peer));
    }
}

/// A tracker carries ids as strings with one character per byte.
fn binary_string(bytes: &[u8]) -> String {
    bytes.iter().map(|b| *b as char).collect()
}

struct Conn {
    rtc: Rtc,
    channel: Option<ChannelId>,
    open: bool,
    initiated: bool,
    remote_id: String,
    /// What the session has sent that the channel hasn't yet taken.
    out: VecDeque<Vec<u8>>,
    born: Instant,
}

struct Offer {
    rtc: Rtc,
    pending: SdpPendingOffer,
    channel: ChannelId,
    made: Instant,
}

enum FromTracker {
    Up(usize),
    Message(usize, Value),
}

struct Link {
    options: Options,
    session: Session,
    outbox: Outbox,
    sockets: Vec<Arc<UdpSocket>>,
    candidates: Vec<Candidate>,
    conns: HashMap<PeerKey, Conn>,
    /// Connections this side has closed, kept until their goodbye is sent.
    closing: Vec<(Rtc, Instant)>,
    offers: HashMap<String, Offer>,
    next_key: PeerKey,
    to_trackers: Vec<mpsc::UnboundedSender<String>>,
    /// When each tracker is next announced to, and how often it asked for.
    announce_at: Vec<(Option<Instant>, Duration)>,
    started: Instant,
}

/// The address this machine uses to reach the wider network, found by
/// asking the system how it would route there. Nothing is sent.
fn outward_address() -> Option<IpAddr> {
    let socket = StdUdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).ok()?;
    socket.connect((Ipv4Addr::new(192, 0, 2, 1), 9)).ok()?;
    Some(socket.local_addr().ok()?.ip()).filter(|ip| !ip.is_unspecified())
}

fn install_crypto() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| str0m::crypto::from_feature_flags().install_process_default());
}

/// One tracker's WebSocket: reconnects for ever, passes messages both ways.
async fn tracker_task(
    index: usize,
    url: String,
    up: mpsc::UnboundedSender<FromTracker>,
    mut down: mpsc::UnboundedReceiver<String>,
) {
    let mut retry = Duration::from_secs(1);
    loop {
        if let Ok((mut socket, _)) = tokio_tungstenite::connect_async(&url).await {
            retry = Duration::from_secs(1);
            // What was queued while it was down is stale.
            while down.try_recv().is_ok() {}
            if up.send(FromTracker::Up(index)).is_err() {
                return;
            }
            loop {
                tokio::select! {
                    message = socket.next() => match message {
                        Some(Ok(Message::Text(text))) => {
                            if let Ok(value) = serde_json::from_str(&text)
                                && up.send(FromTracker::Message(index, value)).is_err()
                            {
                                return;
                            }
                        }
                        Some(Ok(_)) => {}
                        _ => break,
                    },
                    text = down.recv() => match text {
                        Some(text) => {
                            if socket.send(Message::Text(text.into())).await.is_err() {
                                break;
                            }
                        }
                        None => return,
                    },
                }
            }
        }
        tokio::time::sleep(retry).await;
        retry = (retry * 2).min(Duration::from_secs(30));
    }
}

impl Link {
    fn new_rtc(&self) -> Rtc {
        let mut rtc = Rtc::builder().build(Instant::now());
        for candidate in &self.candidates {
            rtc.add_local_candidate(candidate.clone());
        }
        rtc
    }

    fn open_peers(&self) -> usize {
        self.conns.values().filter(|c| c.open).count()
    }

    fn say(&self, tracker: usize, mut message: Value) {
        message["action"] = json!("announce");
        message["info_hash"] = json!(binary_string(&self.options.info_hash));
        message["peer_id"] = json!(binary_string(&self.options.peer_id));
        let _ = self.to_trackers[tracker].send(message.to_string());
    }

    fn announce(&mut self, tracker: usize) {
        let room = self
            .options
            .max_peers
            .saturating_sub(self.conns.len() + self.offers.len());
        let mut offers = Vec::new();
        for _ in 0..OFFERS.min(room) {
            let mut rtc = self.new_rtc();
            let mut api = rtc.sdp_api();
            let channel = api.add_channel("peerquet".into());
            let Some((offer, pending)) = api.apply() else {
                continue;
            };
            // Twenty characters: libtorrent takes an offer with no other.
            let mut id = [0u8; 10];
            if getrandom::fill(&mut id).is_err() {
                continue;
            }
            let id: String = id.iter().map(|b| format!("{b:02x}")).collect();
            offers.push(json!({
                "offer_id": id,
                "offer": { "type": "offer", "sdp": offer.to_sdp_string() },
            }));
            let made = Instant::now();
            self.offers.insert(
                id,
                Offer {
                    rtc,
                    pending,
                    channel,
                    made,
                },
            );
        }
        self.say(
            tracker,
            json!({ "numwant": offers.len(), "uploaded": 0, "downloaded": 0, "offers": offers }),
        );
        let (_, interval) = self.announce_at[tracker];
        let wait = if self.open_peers() < FEW_PEERS {
            interval.min(EAGER_INTERVAL)
        } else {
            interval
        };
        self.announce_at[tracker].0 = Some(Instant::now() + wait);
    }

    fn on_tracker(&mut self, tracker: usize, message: Value) {
        let text = |key: &str| message[key].as_str();
        if text("info_hash") != Some(&binary_string(&self.options.info_hash)) {
            return;
        }
        if let Some(seconds) = message["interval"].as_u64() {
            self.announce_at[tracker].1 = Duration::from_secs(seconds.max(10));
        }
        let Some(remote) = text("peer_id") else {
            return;
        };
        if remote == binary_string(&self.options.peer_id) {
            return;
        }
        let sdp = |key: &str| message[key]["sdp"].as_str();
        if let (Some(sdp), Some(offer_id)) = (sdp("offer"), message.get("offer_id")) {
            // One connection per peer; ours to them may already be open.
            let known = self.conns.values().any(|c| c.open && c.remote_id == remote);
            if known || self.conns.len() >= self.options.max_peers {
                return;
            }
            let Ok(offer) = SdpOffer::from_sdp_string(sdp) else {
                return;
            };
            let mut rtc = self.new_rtc();
            let Ok(answer) = rtc.sdp_api().accept_offer(offer) else {
                return;
            };
            self.say(
                tracker,
                json!({
                    "to_peer_id": remote,
                    "offer_id": offer_id,
                    "answer": { "type": "answer", "sdp": answer.to_sdp_string() },
                }),
            );
            self.adopt(rtc, None, false, remote);
        } else if let (Some(sdp), Some(offer_id)) = (sdp("answer"), text("offer_id")) {
            let Some(mut offer) = self.offers.remove(offer_id) else {
                return;
            };
            let Ok(answer) = SdpAnswer::from_sdp_string(sdp) else {
                return;
            };
            if offer
                .rtc
                .sdp_api()
                .accept_answer(offer.pending, answer)
                .is_ok()
            {
                self.adopt(offer.rtc, Some(offer.channel), true, remote);
            }
        }
    }

    fn adopt(&mut self, rtc: Rtc, channel: Option<ChannelId>, initiated: bool, remote: &str) {
        let key = self.next_key;
        self.next_key += 1;
        self.conns.insert(
            key,
            Conn {
                rtc,
                channel,
                open: false,
                initiated,
                remote_id: remote.to_string(),
                out: VecDeque::new(),
                born: Instant::now(),
            },
        );
    }

    fn on_datagram(&mut self, bytes: &[u8], source: SocketAddr, destination: SocketAddr) {
        let now = Instant::now();
        for conn in self.conns.values_mut() {
            let Ok(contents) = bytes.try_into() else {
                return;
            };
            let input = Input::Receive(
                now,
                Receive {
                    proto: Protocol::Udp,
                    source,
                    destination,
                    contents,
                },
            );
            if conn.rtc.accepts(&input) {
                if conn.rtc.handle_input(input).is_err() {
                    conn.rtc.disconnect();
                }
                return;
            }
        }
    }

    /// Moves everything that can move: what the session wants sent onto the
    /// channels, what the connections want sent onto the sockets, and what
    /// they report into the session. Returns when the connections next need
    /// the time.
    fn pump(&mut self) -> Instant {
        let now = Instant::now();
        let mut deadline = now + Duration::from_millis(100);
        loop {
            let queued = std::mem::take(&mut *self.outbox.lock().unwrap());
            for outgoing in queued {
                match outgoing {
                    Outgoing::Send(key, bytes) => {
                        if let Some(conn) = self.conns.get_mut(&key) {
                            conn.out.extend(bytes.chunks(CHUNK).map(<[u8]>::to_vec));
                        }
                    }
                    // The session already knows; don't tell it.
                    Outgoing::Close(key) => {
                        if let Some(conn) = self.conns.remove(&key) {
                            self.hang_up(conn.rtc, now);
                        }
                    }
                }
            }
            // What each connection has to tell the session, gathered first:
            // telling it may queue more to send.
            let mut reports = Vec::new();
            for (key, conn) in self.conns.iter_mut() {
                if let Some(id) = conn.channel.filter(|_| conn.open) {
                    while let Some(bytes) = conn.out.front() {
                        let Some(mut channel) = conn.rtc.channel(id) else {
                            break;
                        };
                        match channel.write(true, bytes) {
                            Ok(true) => drop(conn.out.pop_front()),
                            Ok(false) => break,
                            Err(_) => {
                                conn.rtc.disconnect();
                                break;
                            }
                        }
                    }
                }
                if !conn.open && now.duration_since(conn.born) > OFFER_LIFE {
                    conn.rtc.disconnect();
                }
                while conn.rtc.is_alive() {
                    match conn.rtc.poll_output() {
                        Ok(Output::Timeout(at)) => {
                            deadline = deadline.min(at);
                            break;
                        }
                        Ok(Output::Transmit(transmit)) => {
                            let socket = self
                                .sockets
                                .iter()
                                .find(|s| s.local_addr().ok() == Some(transmit.source));
                            if let Some(socket) = socket {
                                // A full buffer drops it, as a network would.
                                let _ =
                                    socket.try_send_to(&transmit.contents, transmit.destination);
                            }
                        }
                        Ok(Output::Event(event)) => match event {
                            Event::ChannelOpen(id, _) => {
                                conn.channel = Some(id);
                                conn.open = true;
                                reports.push((*key, Report::Open(conn.initiated)));
                            }
                            Event::ChannelData(data) => {
                                reports.push((*key, Report::Data(data.data)));
                            }
                            Event::ChannelClose(_)
                            | Event::IceConnectionStateChange(IceConnectionState::Disconnected) => {
                                conn.rtc.disconnect();
                            }
                            _ => {}
                        },
                        Err(_) => conn.rtc.disconnect(),
                    }
                }
            }
            let dead: Vec<PeerKey> = self
                .conns
                .iter()
                .filter(|(_, c)| !c.rtc.is_alive())
                .map(|(k, _)| *k)
                .collect();
            for (key, report) in reports {
                match report {
                    Report::Open(initiated) => self.session.connected(key, initiated),
                    Report::Data(bytes) => self.session.received(key, &bytes),
                }
            }
            for key in dead {
                if self.conns.remove(&key).is_some_and(|c| c.open) {
                    self.session.closed(key);
                }
            }
            if self.outbox.lock().unwrap().is_empty() {
                break;
            }
        }
        self.offers
            .retain(|_, offer| now.duration_since(offer.made) < OFFER_LIFE);
        self.drain(now);
        deadline
    }

    /// Closes a connection so that the peer knows it: a connection merely
    /// dropped looks to the other end like one still open, and a peer that
    /// is slow to notice may refuse this address another.
    fn hang_up(&mut self, mut rtc: Rtc, now: Instant) {
        if rtc.close().is_ok() {
            self.closing.push((rtc, now));
        }
    }

    /// Sends what closed connections still have to say.
    fn drain(&mut self, now: Instant) {
        for (rtc, _) in &mut self.closing {
            let _ = rtc.handle_input(Input::Timeout(now));
            while rtc.is_alive() {
                match rtc.poll_output() {
                    Ok(Output::Transmit(transmit)) => {
                        let socket = self
                            .sockets
                            .iter()
                            .find(|s| s.local_addr().ok() == Some(transmit.source));
                        if let Some(socket) = socket {
                            let _ = socket.try_send_to(&transmit.contents, transmit.destination);
                        }
                    }
                    Ok(Output::Event(_)) => {}
                    Ok(Output::Timeout(_)) => break,
                    Err(_) => rtc.disconnect(),
                }
            }
        }
        self.closing
            .retain(|(rtc, since)| rtc.is_alive() && now.duration_since(*since) < CLOSE_LIFE);
    }

    /// Leaves the swarm: the trackers are told, and every peer sees its
    /// connection close.
    async fn leave(&mut self) {
        for tracker in 0..self.to_trackers.len() {
            self.say(tracker, json!({ "event": "stopped" }));
        }
        // Each tracker's task sends what is queued for it and ends.
        self.to_trackers.clear();
        self.offers.clear();
        let began = Instant::now();
        for (key, conn) in std::mem::take(&mut self.conns) {
            self.hang_up(conn.rtc, began);
            if conn.open {
                self.session.closed(key);
            }
        }
        while !self.closing.is_empty() && began.elapsed() < LEAVE_LIFE {
            self.drain(Instant::now());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    fn tick(&mut self) {
        let now = Instant::now();
        for conn in self.conns.values_mut() {
            if conn.rtc.handle_input(Input::Timeout(now)).is_err() {
                conn.rtc.disconnect();
            }
        }
        self.session
            .tick(now.duration_since(self.started).as_millis() as u64);
        for tracker in 0..self.announce_at.len() {
            if self.announce_at[tracker].0.is_some_and(|at| at <= now) {
                self.announce(tracker);
            }
        }
    }
}

enum Report {
    Open(bool),
    Data(Vec<u8>),
}

/// Something for the link's task to do between its own work: the future
/// resolves to a closure that is run on the task, with nothing locked.
pub type Chore = Box<dyn FnOnce() + Send>;

/// Runs a session's link to its peers until every sender of `chores` is
/// dropped, and then leaves the swarm in good order before returning: so
/// hold a sender for as long as the link should run, and drop it rather
/// than the task to stop. `chores`
/// lets other tasks have work done in step with the link (the seeder's disk
/// reads answer through it).
pub async fn run(
    session: Session,
    Queue(outbox): Queue,
    options: Options,
    mut chores: mpsc::UnboundedReceiver<Chore>,
) -> Result<()> {
    install_crypto();
    // One socket per address, so each datagram's destination is known.
    let mut addresses = vec![IpAddr::V4(Ipv4Addr::LOCALHOST)];
    addresses.extend(outward_address());
    let (mut sockets, mut candidates) = (Vec::new(), Vec::new());
    for address in addresses {
        let socket = UdpSocket::bind((address, options.udp_port))
            .await
            .with_context(|| format!("binding UDP {address}:{}", options.udp_port))?;
        let local = socket.local_addr()?;
        candidates.push(Candidate::host(local, "udp")?);
        if !address.is_loopback() {
            for public in &options.public {
                let public = SocketAddr::new(*public, local.port());
                candidates.push(Candidate::server_reflexive(public, local, "udp")?);
            }
        }
        sockets.push(Arc::new(socket));
    }

    let (net_tx, mut net_rx) = mpsc::unbounded_channel();
    for socket in &sockets {
        let (socket, net_tx) = (socket.clone(), net_tx.clone());
        tokio::spawn(async move {
            let local = socket.local_addr().unwrap();
            let mut buf = vec![0; 2000];
            while let Ok((n, source)) = socket.recv_from(&mut buf).await {
                if net_tx.send((buf[..n].to_vec(), source, local)).is_err() {
                    break;
                }
            }
        });
    }
    let (up_tx, mut up_rx) = mpsc::unbounded_channel();
    let mut to_trackers = Vec::new();
    for (index, url) in options.trackers.iter().enumerate() {
        let (down_tx, down_rx) = mpsc::unbounded_channel();
        to_trackers.push(down_tx);
        tokio::spawn(tracker_task(index, url.clone(), up_tx.clone(), down_rx));
    }

    let mut link = Link {
        announce_at: vec![(None, Duration::from_secs(120)); options.trackers.len()],
        options,
        session,
        outbox,
        sockets,
        candidates,
        conns: HashMap::new(),
        closing: Vec::new(),
        offers: HashMap::new(),
        next_key: 1,
        to_trackers,
        started: Instant::now(),
    };
    loop {
        let deadline = link.pump();
        tokio::select! {
            Some((bytes, source, destination)) = net_rx.recv() => {
                link.on_datagram(&bytes, source, destination);
            }
            Some(event) = up_rx.recv() => match event {
                FromTracker::Up(tracker) => link.announce(tracker),
                FromTracker::Message(tracker, message) => link.on_tracker(tracker, message),
            },
            chore = chores.recv() => match chore {
                Some(chore) => chore(),
                // Nobody holds the other end any more: time to go.
                None => {
                    link.leave().await;
                    return Ok(());
                }
            },
            _ = tokio::time::sleep_until(deadline.into()) => link.tick(),
        }
    }
}
