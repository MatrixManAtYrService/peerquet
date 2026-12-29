// Finds out which snapshot is current: fetches the pointer file from each
// place it is published, keeps the newest that passes its check, and
// remembers it, so that the page still starts when every one of those
// places is unreachable.
//
//   import init, { Engine, readPointer } from './pkg/peerquet.js';
//   import { boot } from './boot.js';
//   const found = await boot(readPointer, {
//     pointers: ['https://raw.example/me/index/pointer/pointer.json', ...],
//     key: '<the publisher's public key, 64 hex digits>',   // optional
//   });
//   const engine = await Engine.open(found);
//
// With `key`, a pointer must be signed by it, so the places it is fetched
// from need not be trusted. Without, they must be.
//
// A pointer older than one already seen (a lower `seq`) is never used, even
// if it is all that the network offers: the remembered one is used instead.
//
// Addresses in a pointer may be relative to where the pointer was fetched.
//
// Returns Engine.open's options ({ id, bases, trackers, iceServers }) and
// { seq, name, from }, where `from` is the pointer's URL or 'memory'.

const TIMEOUT = 8000;

async function fetchText(url, timeout) {
  const response = await fetch(url, { cache: 'no-cache', signal: AbortSignal.timeout(timeout) });
  if (!response.ok) throw new Error(`HTTP ${response.status}`);
  return response.text();
}

export async function boot(readPointer, { pointers, key, storage = globalThis.localStorage, timeout = TIMEOUT }) {
  const slot = 'peerquet:pointer:' + (key || pointers.join(' '));
  const read = (text, from) => {
    const pointer = JSON.parse(readPointer(text, key));
    // Relative addresses are relative to the pointer; a tracker's is ws(s).
    const absolute = address => new URL(address, from).href;
    return {
      ...pointer,
      text,
      from,
      bases: pointer.bases.map(absolute),
      trackers: pointer.trackers.map(t => absolute(t).replace(/^http/, 'ws')),
    };
  };

  const problems = [];
  let best = null;
  try {
    const kept = JSON.parse(storage?.getItem(slot) ?? 'null');
    if (kept) best = { ...read(kept.text, kept.from), from: 'memory', at: kept.from };
  } catch (e) {
    problems.push(`remembered pointer: ${e.message}`);
  }
  const fetched = await Promise.allSettled(pointers.map(async url => {
    const absolute = new URL(url, globalThis.location?.href).href;
    return read(await fetchText(absolute, timeout), absolute);
  }));
  fetched.forEach((result, i) => {
    if (result.status === 'rejected') problems.push(`${pointers[i]}: ${result.reason?.message ?? result.reason}`);
    else if (best && result.value.seq < best.seq) problems.push(`${pointers[i]}: older (seq ${result.value.seq}) than one already seen (seq ${best.seq})`);
    else if (!best || result.value.seq > best.seq) best = result.value;
  });
  if (!best) throw new Error('no usable pointer: ' + problems.join('; '));
  if (best.from !== 'memory') {
    try { storage?.setItem(slot, JSON.stringify({ text: best.text, from: best.from })); } catch {}
  }
  return {
    id: best.id,
    bases: best.bases,
    trackers: best.trackers,
    iceServers: best.stun.length ? [{ urls: best.stun }] : [],
    seq: best.seq,
    name: best.name,
    from: best.from,
    problems,
  };
}
