# A lazy manifest (not built)

Notes for when the manifest gets too big to download whole. Nothing here is
implemented; the point is to record what the problem is, what the options
are, and which parts of today's code each one touches.

## The problem

A reader must hold the whole manifest before it can read anything: the
manifest is one BitTorrent v2 info dictionary, and its id is the SHA-256 of
all its bytes, so no part of it can be checked without the rest.

Each file costs about 80 bytes plus its name (a `length`, a 32-byte
`pieces root`, and the dictionary framing). Rough sizes:

| files     | manifest |
|-----------|----------|
| 100       | 10 KB    |
| 25,000    | 2–3 MB   |
| 1,000,000 | ~100 MB  |

ATor's index is the middle row because of `contents/torrent/<btih>.parquet`,
one small file per torrent. Two or three megabytes before first paint is
tolerable; it is fetched once per snapshot and could be cached. It stops
being tolerable somewhere past 100,000 files, and `MAX_MANIFEST` (64 MiB, in
`crates/store/src/verified.rs`) refuses anything larger outright.

Two neighbours grow with the same numbers and would be hit at about the same
time:

- **The bitfield.** A peer announces what it holds as one bit per 16 KiB
  block of the whole snapshot. 30 GB is about 2 million blocks: a 250 KB
  message per connection.
- **The piece map.** Blocks are numbered across the snapshot in file-tree
  order (`Layout` in `crates/core/src/manifest.rs`), so a reader needs every
  file's length to turn "block 7 of file X" into a piece number.

Hashes are *not* part of this problem. Over peers they are already fetched
in spans of 512 with a proof to the file's root (BEP 52 hash requests), so a
reader only fetches hashes for the parts of a file it reads. Over HTTP a
file's whole leaf layer is fetched on first read (0.2% of the file).

## First, the cheap fix: fewer files

The manifest is big only when there are many files. A publisher that packs
its small files avoids all of this:

- 25,000 per-torrent Parquet files become a few dozen Parquet files
  partitioned by info-hash prefix (`contents/by-prefix/ab.parquet`), each
  sorted by info-hash so one torrent is one row group or a few pages.
- This is also the shape a search over the content index needs, so the
  change to ATor's `contents.py` pays twice.

Do this before building anything below. A lazy manifest is for publishers
who can't or won't reshape their data.

## Option A: sub-manifests (recommended if it comes to it)

Split the tree. The top manifest lists the files that every reader needs
plus, for each large directory, one ordinary file that is itself a manifest
for that directory:

```text
top manifest (info dict, id = what the pointer names)
  torrents.parquet
  hourly.parquet
  .peerquet/sub/contents/torrent/0     <- an info dict for contents/torrent/0*
  .peerquet/sub/contents/torrent/1     <- ... and so on
```

- A sub-manifest is a file in its parent, so it has a length and a pieces
  root there and is fetched and checked like any file, lazily, on the first
  read under its directory.
- A sub-manifest is also a valid v2 info dictionary on its own, so its
  SHA-256 is a v2 info-hash and the directory is a standard torrent that
  other clients can seed. Nothing leaves BEP 52.
- Path lookup becomes "longest mounted prefix": `Manifest::files` stays the
  API, with a second map from directory prefix to the sub-manifest's entry.
  `VerifiedSource::len` and `read` become the only places that can now wait
  on a fetch before answering.

What it costs:

- **Each sub-manifest is its own piece space**, and so, to a standard
  client, its own swarm (the handshake carries one info-hash). Options, in
  order of preference: (1) one extension message (BEP 10) that lets a
  connection switch or add an info-hash, so one WebRTC connection serves the
  whole tree and conformant clients simply never see it; (2) announce and
  connect per sub-manifest, which is simple and standard but slow to start
  because every directory pays a tracker round trip and a WebRTC handshake.
- **The publisher chooses the split.** `peerquet manifest` would take a
  threshold (say, split any directory with more than 2,000 entries, by name
  prefix until each part is under it) so the layout is a pure function of
  the folder and republishing is still idempotent.
- **Seeders** need to know the tree of sub-manifests to announce all of
  them; they have the files, so they can.

What changes in the code: `Manifest::decode` (recognise the mount files),
`Layout` (one per manifest instead of one), `Node` in `crates/swarm` (keyed
by info-hash rather than assuming one), `publish.rs` (write the split), and
the pane's "whole index in grey" (it can only draw directories it has the
sub-manifest for; the rest is one grey box sized from the parent's entry).

## Option B: address blocks by file, not by snapshot

Keep one swarm, but stop numbering blocks across the whole snapshot. A
block request names `(pieces root, block index)`; a "have" names a root and
a range. The manifest then need not be known to exchange data, and a
directory listing can be any verified file (a sorted table of name, length,
root) read by range like everything else.

This is the cleanest design and the least compatible: `request`, `piece`,
`have` and `bitfield` in BitTorrent all use a snapshot-wide piece index, so
a standard client could not take part. Only worth it if interop with other
clients turns out not to matter.

## Option C: make the one manifest readable in pieces

Publish, beside the id, the merkle root of the manifest's own bytes (in the
pointer file), so any 16 KiB piece of it can be checked alone; then binary
search the bencoded dictionary, which is sorted by name. It keeps one piece
space and one swarm, but the piece map problem stays (a block's number
depends on the lengths of every file before it), so it needs an extra
published table of first-piece offsets. More moving parts than A for less.

## Signs that it is time

- A real snapshot's manifest passes ~5 MB, or first paint is visibly waiting
  on the manifest (`Engine.open` time on a cold cache).
- Bitfields show up in a profile of connection setup.
- Someone wants to publish a tree they can't repack.
