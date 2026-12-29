// Finds peers through trackers and holds the WebRTC connections to them.
// What travels over those connections is the wasm module's business: this
// file only reports "a connection opened", "these bytes arrived", "it
// closed", and sends what it is given.
//
// The tracker protocol is WebTorrent's (see crates/cli/src/tracker.rs): we
// announce the snapshot with a few WebRTC offers, the tracker hands each to
// another peer, and answers come back the same way. With several trackers
// each is announced to on its own; one that is down is retried quietly. Offers carry all their
// ICE candidates (no trickling), so one message each way sets up a
// connection.
//
//   opts: { trackers, infoHash, peerId, iceServers }
//   on:   { open(key, initiated), data(key, Uint8Array), close(key), tick(ms) }
//   returns { send(key, Uint8Array), close(key), stop(), stats() }

const OFFERS = 5;            // offers per announce
const MAX_PEERS = 20;
const OFFER_LIFE = 30_000;   // an offer nobody answers is abandoned after this
const FEW_PEERS = 3;         // below this, announce more often
const EAGER_INTERVAL = 15_000;
const GATHER_LIMIT = 3_000;  // send an offer with the candidates found by then
const LEAVE_GRACE = 300;    // between closing a peer's channel and its connection
const CHUNK = 64 * 1024;     // the largest message every browser's data channel takes

export function startSwarm(opts, on) {
  const config = { iceServers: opts.iceServers || [] };
  const peers = new Map();   // key -> { pc, channel, remoteId, open }
  const openIds = new Map(); // remote peer id -> key, for open connections
  const offers = new Map();  // offer id -> { pc, channel, timer }
  let nextKey = 1, stopped = false;
  const trackers = opts.trackers.map(url => ({ url, socket: null, interval: 120_000, timer: 0, retry: 1000 }));

  const ticker = setInterval(() => on.tick(performance.now()), 250);

  function gathered(pc) {
    return new Promise(resolve => {
      if (pc.iceGatheringState === 'complete') return resolve();
      pc.addEventListener('icegatheringstatechange', () => {
        if (pc.iceGatheringState === 'complete') resolve();
      });
      setTimeout(resolve, GATHER_LIMIT);
    });
  }

  // Takes charge of a connection whose data channel exists.
  function adopt(pc, channel, remoteId, initiated) {
    const key = nextKey++;
    const peer = { pc, channel, remoteId, open: false };
    peers.set(key, peer);
    channel.binaryType = 'arraybuffer';
    const opened = () => {
      if (stopped || !peers.has(key) || peer.open) return;
      peer.open = true;
      openIds.set(remoteId, key);
      on.open(key, initiated);
    };
    const closed = () => {
      if (!peers.delete(key)) return;
      if (openIds.get(remoteId) === key) openIds.delete(remoteId);
      try { pc.close(); } catch {}
      if (peer.open) on.close(key);
    };
    peer.closed = closed;
    channel.onmessage = e => { if (peers.has(key)) on.data(key, new Uint8Array(e.data)); };
    channel.onclose = closed;
    channel.onerror = closed;
    pc.addEventListener('connectionstatechange', () => {
      if (['failed', 'closed'].includes(pc.connectionState)) closed();
    });
    if (channel.readyState === 'open') opened(); else channel.onopen = opened;
    // A connection that never opens is given up on.
    setTimeout(() => { if (!peer.open) closed(); }, OFFER_LIFE);
  }

  async function makeOffer() {
    const pc = new RTCPeerConnection(config);
    const channel = pc.createDataChannel('peerquet');
    await pc.setLocalDescription(await pc.createOffer());
    await gathered(pc);
    // Twenty characters: libtorrent takes an offer with no other.
    const id = Array.from(crypto.getRandomValues(new Uint8Array(10)), b => b.toString(16).padStart(2, '0')).join('');
    const timer = setTimeout(() => { offers.delete(id); pc.close(); }, OFFER_LIFE);
    offers.set(id, { pc, channel, timer });
    return { offer_id: id, offer: { type: 'offer', sdp: pc.localDescription.sdp } };
  }

  const up = tracker => tracker.socket && tracker.socket.readyState === WebSocket.OPEN;

  function say(tracker, message) {
    if (up(tracker)) {
      tracker.socket.send(JSON.stringify({ action: 'announce', info_hash: opts.infoHash, peer_id: opts.peerId, ...message }));
    }
  }

  async function announce(tracker) {
    clearTimeout(tracker.timer);
    if (stopped || !up(tracker)) return;
    const room = Math.max(0, Math.min(OFFERS, MAX_PEERS - peers.size - offers.size));
    let made = [];
    try { made = await Promise.all(Array.from({ length: room }, makeOffer)); }
    catch (e) { console.warn('peerquet: could not make WebRTC offers', e); }
    say(tracker, { numwant: made.length, uploaded: 0, downloaded: 0, offers: made });
    const open = [...peers.values()].filter(p => p.open).length;
    const wait = open < FEW_PEERS ? Math.min(tracker.interval, EAGER_INTERVAL) : tracker.interval;
    tracker.timer = setTimeout(() => announce(tracker), wait);
  }

  async function onOffer(tracker, message) {
    // One connection per peer; ours to them may already be open.
    if (openIds.has(message.peer_id) || peers.size >= MAX_PEERS) return;
    const pc = new RTCPeerConnection(config);
    let adopted = false;
    pc.ondatachannel = e => { adopted = true; adopt(pc, e.channel, message.peer_id, false); };
    setTimeout(() => { if (!adopted) pc.close(); }, OFFER_LIFE);
    await pc.setRemoteDescription(message.offer);
    await pc.setLocalDescription(await pc.createAnswer());
    await gathered(pc);
    say(tracker, { to_peer_id: message.peer_id, offer_id: message.offer_id, answer: { type: 'answer', sdp: pc.localDescription.sdp } });
  }

  async function onAnswer(message) {
    const offer = offers.get(message.offer_id);
    if (!offer) return;
    offers.delete(message.offer_id);
    clearTimeout(offer.timer);
    // If they also took up an offer of ours, or we one of theirs, there are
    // briefly two connections; the wasm side decides which survives, the
    // same way on both ends.
    adopt(offer.pc, offer.channel, message.peer_id, true);
    await offer.pc.setRemoteDescription(message.answer);
  }

  function connect(tracker) {
    if (stopped) return;
    let socket;
    try { socket = tracker.socket = new WebSocket(tracker.url); }
    catch (e) { return console.warn('peerquet: not a usable tracker address', tracker.url, e); }
    socket.onopen = () => { tracker.retry = 1000; announce(tracker); };
    socket.onmessage = e => {
      let message;
      try { message = JSON.parse(e.data); } catch { return; }
      if (message.info_hash !== opts.infoHash || message.peer_id === opts.peerId) return;
      if (message.interval) tracker.interval = Math.max(10, message.interval) * 1000;
      const failed = e => console.warn('peerquet: a WebRTC handshake failed', e);
      if (message.offer && message.peer_id) onOffer(tracker, message).catch(failed);
      else if (message.answer && message.offer_id) onAnswer(message).catch(failed);
    };
    socket.onclose = () => {
      clearTimeout(tracker.timer);
      if (!stopped) setTimeout(() => connect(tracker), tracker.retry);
      tracker.retry = Math.min(tracker.retry * 2, 30_000);
    };
  }
  trackers.forEach(connect);

  return {
    // Called from inside the wasm module while it is busy: neither of these
    // may call back into it before returning.
    send(key, bytes) {
      const peer = peers.get(key);
      if (!peer || !peer.open) return;
      try {
        for (let at = 0; at < bytes.length; at += CHUNK) peer.channel.send(bytes.subarray(at, at + CHUNK));
      } catch {
        setTimeout(peer.closed);
      }
    },
    close(key) {
      const peer = peers.get(key);
      if (!peer) return;
      // The module already knows; don't tell it.
      peers.delete(key);
      if (openIds.get(peer.remoteId) === key) openIds.delete(peer.remoteId);
      try { peer.pc.close(); } catch {}
    },
    // Leaves, and says so: the trackers are told, and each peer sees its
    // data channel close, so that none is left waiting on a peer that has
    // gone without a word.
    stop() {
      stopped = true;
      clearInterval(ticker);
      for (const tracker of trackers) {
        clearTimeout(tracker.timer);
        say(tracker, { event: 'stopped' });
        if (tracker.socket) tracker.socket.close();
      }
      const leaving = [...peers.entries()];
      for (const { pc, timer } of offers.values()) { clearTimeout(timer); pc.close(); }
      peers.clear(); offers.clear(); openIds.clear();
      for (const [key, peer] of leaving) {
        // The channel first, and the connection a moment later: closing
        // the connection at once can cut the channel's goodbye off.
        try { peer.channel.close(); } catch {}
        setTimeout(() => { try { peer.pc.close(); } catch {} }, LEAVE_GRACE);
        if (peer.open) on.close(key);
      }
    },
    stats() {
      return { open: [...peers.values()].filter(p => p.open).length, connecting: peers.size + offers.size, tracker: trackers.some(up), trackers: trackers.filter(up).length };
    },
  };
}
