# The pointer

A snapshot's id changes every time the data does. The pointer is the small
file that says which id is current, so that a page is told where the pointer
is (or who signs it) once and never needs changing after.

The format, and how the signature is made, is described at the top of
`crates/core/src/pointer.rs`.

## Publishing

```sh
peerquet manifest data/                       # describe the folder; prints the id
peerquet keygen publisher.key                 # once; prints the public key
peerquet pointer data/ \
    --base https://data.example/index/ \      # where data/ is served (repeat for mirrors)
    --tracker wss://tracker.example/ \        # where readers find each other (repeatable)
    --key publisher.key \                     # optional: sign it
    --out pointer.json
```

Then put `pointer.json` wherever the page looks for it: commit it to a git
repository, upload it beside the data, or both.

`seq` defaults to the time in seconds, so a later pointer always outranks an
earlier one without anyone keeping count.

## Reading

`web/boot.js` does the page's side:

```js
const found = await boot(readPointer, { pointers: [url, ...], key });
const engine = await Engine.open(found);
```

- It fetches every URL, keeps the pointer with the highest `seq` that passes,
  and remembers it in `localStorage`.
- A pointer with a lower `seq` than the remembered one is refused, so an old
  pointer can't be replayed to roll readers back.
- If nothing can be fetched, the remembered pointer is used. Together with
  the block cache, a returning reader needs no server at all to start.

## Who is trusted

The pointer is the root of trust: whoever can change what the page accepts
as the pointer decides what data the page shows. Everything after it
(mirrors, trackers, peers) is checked against the id and trusted for nothing.

- **Unsigned:** the page trusts each pointer URL. Use places the publisher
  controls and the data's hosts don't (a git host's raw URLs).
- **Signed, with the key in the page:** the pointer can come from anywhere,
  including the same mirrors as the data. The page trusts only its own
  source (which names the key) and the key's holder.

All of a pointer is signed, including the lists of mirrors and trackers, so
a tampered copy can't steer readers to a tracker of its choosing.

## Not built

- **Publishing to the BitTorrent DHT.** What is signed is already a BEP 44
  mutable item whose value is a BEP 46 pointer (`ih`) with extra keys, so the
  same key and signature could be put on the DHT; browsers can't reach the
  DHT, so it would help native readers only.
- **Key rotation.** A page pins one key. Changing it means changing the page.
- **Peers passing the pointer on.** A reader with a newer signed pointer
  could hand it to peers over the wire (an extension message), so readers
  would learn of a new snapshot from the swarm when every pointer URL is
  down. Only makes sense for signed pointers.
