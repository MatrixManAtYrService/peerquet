// The browser's lasting block store, in IndexedDB. Nothing here is trusted:
// whatever comes back out is checked again by the engine before it is used,
// so a damaged or tampered database costs a refetch and nothing else.
//
// Four object stores, all keyed by bytes:
//
//   blocks     file root (32) + block number (4, big-endian) -> the block
//   spans      file root (32) + span number (4, big-endian)  -> hashes
//   held       file root (32) -> a bitmap of the blocks stored for that root
//   manifests  manifest id (32) -> the manifest
//
// Blocks are filed by their file's root, not by snapshot, so a file that is
// unchanged from one snapshot to the next is not fetched again.
//
// Loads and saves are gathered into one transaction per turn of the event
// loop (saves, per 50 ms), since one transaction per block is far slower.

const STORES = ['blocks', 'spans', 'held', 'manifests'];
const SAVE_DELAY = 50;
const SAVE_BATCH = 256;

const done = request => new Promise((resolve, reject) => {
  request.onsuccess = () => resolve(request.result);
  request.onerror = () => reject(request.error);
});

// `on.loaded(piece, block | undefined, hashes | undefined)` answers each
// load, and `on.saved(piece, ok)` each save. Rejects if there is no usable
// IndexedDB (some private modes).
export async function openCache(name, on) {
  const opening = indexedDB.open(name, 1);
  opening.onupgradeneeded = () => {
    for (const store of STORES) opening.result.createObjectStore(store);
  };
  const db = await done(opening);
  // Another tab wants to change the layout: let it.
  db.onversionchange = () => db.close();

  let loads = [], saves = [], loadTimer = null, saveTimer = null, closed = false;

  function flushLoads() {
    loadTimer = null;
    const batch = loads;
    loads = [];
    const answers = batch.map(() => [undefined, undefined]);
    const finish = () => batch.forEach((load, i) => on.loaded(load.piece, ...answers[i]));
    let tx;
    try { tx = db.transaction(['blocks', 'spans'], 'readonly'); }
    catch { return finish(); }
    batch.forEach((load, i) => {
      tx.objectStore('blocks').get(load.key).onsuccess = e => {
        if (e.target.result) answers[i][0] = new Uint8Array(e.target.result);
      };
      if (load.span) {
        tx.objectStore('spans').get(load.span).onsuccess = e => {
          if (e.target.result) answers[i][1] = new Uint8Array(e.target.result);
        };
      }
    });
    tx.oncomplete = tx.onabort = finish;
  }

  function flushSaves() {
    clearTimeout(saveTimer);
    saveTimer = null;
    const batch = saves;
    saves = [];
    const finish = ok => batch.forEach(save => on.saved(save.piece, ok));
    let tx;
    try { tx = db.transaction(['blocks', 'spans', 'held'], 'readwrite', { durability: 'relaxed' }); }
    catch { return finish(false); }
    // Which blocks of each root this batch adds.
    const added = new Map();
    for (const save of batch) {
      tx.objectStore('blocks').put(save.data, save.key);
      if (save.span) tx.objectStore('spans').put(save.hashes, save.span);
      const root = save.key.subarray(0, 32);
      const id = root.join();
      if (!added.has(id)) added.set(id, { root, blocks: [] });
      added.get(id).blocks.push(save.block);
    }
    // Read each bitmap inside the transaction, so that two tabs saving
    // blocks of one file don't lose each other's bits.
    const held = tx.objectStore('held');
    for (const { root, blocks } of added.values()) {
      held.get(root).onsuccess = e => {
        const size = Math.max(...blocks) + 8 >> 3;
        let bits = e.target.result ? new Uint8Array(e.target.result) : new Uint8Array(size);
        if (bits.length < size) {
          const grown = new Uint8Array(size);
          grown.set(bits);
          bits = grown;
        }
        for (const block of blocks) bits[block >> 3] |= 0x80 >> (block & 7);
        held.put(bits, root);
      };
    }
    tx.oncomplete = () => finish(true);
    // Most likely the origin's storage quota.
    tx.onabort = () => finish(false);
  }

  return {
    load(piece, key, span) {
      if (closed) return queueMicrotask(() => on.loaded(piece));
      loads.push({ piece, key, span });
      loadTimer ??= setTimeout(flushLoads, 0);
    },
    save(piece, key, block, data, span, hashes) {
      if (closed) return queueMicrotask(() => on.saved(piece, false));
      saves.push({ piece, key, block, data, span, hashes });
      if (saves.length >= SAVE_BATCH) flushSaves();
      else saveTimer ??= setTimeout(flushSaves, SAVE_DELAY);
    },
    // Every bitmap in the cache: [roots, bitmaps], in step.
    async held() {
      const tx = db.transaction('held', 'readonly');
      const [roots, bitmaps] = await Promise.all([
        done(tx.objectStore('held').getAllKeys()),
        done(tx.objectStore('held').getAll()),
      ]);
      return [roots.map(root => new Uint8Array(root)), bitmaps.map(bits => new Uint8Array(bits))];
    },
    async manifest(id) {
      const found = await done(db.transaction('manifests').objectStore('manifests').get(id));
      return found && new Uint8Array(found);
    },
    async putManifest(id, bytes) {
      await done(db.transaction('manifests', 'readwrite').objectStore('manifests').put(bytes, id));
    },
    // Bytes this origin has stored and may store, as the browser estimates.
    async usage() {
      const { usage = 0, quota = 0 } = await (navigator.storage?.estimate?.() ?? {});
      return [usage, quota];
    },
    close() {
      closed = true;
      if (saves.length) flushSaves();
      db.close();
    },
  };
}

// Forgets everything stored under `name`.
export function clearCache(name) {
  return done(indexedDB.deleteDatabase(name));
}
