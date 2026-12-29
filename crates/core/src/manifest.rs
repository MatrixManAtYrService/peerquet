//! The manifest: every file in a snapshot, with its length and merkle root.
//!
//! It is a BitTorrent v2 info dictionary (BEP 52) with 16 KiB pieces, so
//! wrapping it as `{"info": <manifest>, "piece layers": ...}` gives a standard
//! v2 .torrent, and the manifest's id (the SHA-256 of its bytes) is that
//! torrent's v2 info-hash:
//!
//! ```text
//! { "file tree":    { "daily": { "2026.parquet": { "": { "length": 17000000,
//!                                                        "pieces root": <32 bytes> } } } },
//!   "meta version": 2,
//!   "name":         "ator-index",
//!   "piece length": 16384 }
//! ```
//!
//! With 16 KiB pieces a file's piece layer is its merkle tree's leaf layer:
//! the hash of each block. That layer is what a reader needs to check any
//! block of the file on its own, and it is published per file, to be fetched
//! when the file is first read.

use std::collections::{BTreeMap, HashMap};

use sha2::{Digest, Sha256};

use crate::bencode::Value;
use crate::merkle::{self, BLOCK_SIZE, Hash};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileEntry {
    pub length: u64,
    /// `None` only for an empty file.
    pub root: Option<Hash>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    pub name: String,
    /// By path, components joined with `/`.
    pub files: BTreeMap<String, FileEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error(pub String);

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "bad manifest: {}", self.0)
    }
}

impl std::error::Error for Error {}

fn bad<T>(what: impl Into<String>) -> Result<T, Error> {
    Err(Error(what.into()))
}

/// A path component a reader can safely join to a directory or URL.
fn safe_component(c: &[u8]) -> bool {
    !c.is_empty()
        && c != b"."
        && c != b".."
        && !c.contains(&b'/')
        && !c.contains(&b'\\')
        && !c.contains(&0)
}

impl Manifest {
    /// The id a reader is given to find and check a manifest: the SHA-256 of
    /// its encoding.
    pub fn id_of(encoded: &[u8]) -> Hash {
        Sha256::digest(encoded).into()
    }

    pub fn id(&self) -> Hash {
        Self::id_of(&self.encode())
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut tree = BTreeMap::new();
        for (path, file) in &self.files {
            let mut dir = &mut tree;
            let mut parts = path.split('/').peekable();
            while let Some(part) = parts.next() {
                let child = dir
                    .entry(part.as_bytes().to_vec())
                    .or_insert_with(|| Value::Dict(BTreeMap::new()));
                let Value::Dict(child) = child else {
                    unreachable!()
                };
                if parts.peek().is_none() {
                    let mut leaf =
                        BTreeMap::from([(b"length".to_vec(), Value::Int(file.length as i64))]);
                    if let Some(root) = &file.root {
                        leaf.insert(b"pieces root".to_vec(), Value::bytes(root));
                    }
                    child.insert(Vec::new(), Value::Dict(leaf));
                }
                dir = child;
            }
        }
        Value::Dict(BTreeMap::from([
            (b"file tree".to_vec(), Value::Dict(tree)),
            (b"meta version".to_vec(), Value::Int(2)),
            (b"name".to_vec(), Value::bytes(&self.name)),
            (b"piece length".to_vec(), Value::Int(BLOCK_SIZE as i64)),
        ]))
        .encode()
    }

    /// Decodes a manifest, refusing anything this code wouldn't have written
    /// the same way: other piece lengths, unknown keys, unsafe paths.
    pub fn decode(encoded: &[u8]) -> Result<Manifest, Error> {
        let value = Value::decode(encoded).map_err(|e| Error(e.to_string()))?;
        let Some(info) = value.as_dict() else {
            return bad("not a dictionary");
        };
        if info.keys().any(|k| {
            ![&b"file tree"[..], b"meta version", b"name", b"piece length"].contains(&&k[..])
        }) {
            return bad("unknown key");
        }
        if info.get(&b"meta version"[..]).and_then(Value::as_int) != Some(2) {
            return bad("meta version is not 2");
        }
        if info.get(&b"piece length"[..]).and_then(Value::as_int) != Some(BLOCK_SIZE as i64) {
            return bad("piece length is not 16 KiB");
        }
        let name = info
            .get(&b"name"[..])
            .and_then(Value::as_bytes)
            .filter(|n| safe_component(n));
        let Some(name) = name.and_then(|n| String::from_utf8(n.to_vec()).ok()) else {
            return bad("bad name");
        };
        let Some(tree) = info.get(&b"file tree"[..]).and_then(Value::as_dict) else {
            return bad("no file tree");
        };
        let mut files = BTreeMap::new();
        walk(tree, &mut Vec::new(), &mut files)?;
        Ok(Manifest { name, files })
    }
}

fn walk(
    dir: &BTreeMap<Vec<u8>, Value>,
    path: &mut Vec<String>,
    files: &mut BTreeMap<String, FileEntry>,
) -> Result<(), Error> {
    for (name, child) in dir {
        let Some(child) = child.as_dict() else {
            return bad("a tree entry is not a dictionary");
        };
        let Some(name) = Some(name)
            .filter(|n| safe_component(n))
            .and_then(|n| String::from_utf8(n.clone()).ok())
        else {
            return bad("unsafe path");
        };
        path.push(name);
        if let Some(leaf) = child.get(&b""[..]) {
            if child.len() != 1 {
                return bad("an entry is both a file and a directory");
            }
            let Some(leaf) = leaf.as_dict() else {
                return bad("a file entry is not a dictionary");
            };
            let length = leaf
                .get(&b"length"[..])
                .and_then(Value::as_int)
                .and_then(|l| u64::try_from(l).ok());
            let Some(length) = length else {
                return bad("a file has no length");
            };
            let root = match leaf.get(&b"pieces root"[..]).map(Value::as_bytes) {
                None => None,
                Some(Some(r)) if r.len() == 32 => Some(Hash::try_from(r).unwrap()),
                Some(_) => return bad("a pieces root is not 32 bytes"),
            };
            if root.is_some() != (length > 0) || leaf.len() != 1 + root.is_some() as usize {
                return bad("a file entry has the wrong keys");
            }
            files.insert(path.join("/"), FileEntry { length, root });
        } else if child.is_empty() {
            return bad("an empty directory");
        } else {
            walk(child, path, files)?;
        }
        path.pop();
    }
    Ok(())
}

/// A file's place among the snapshot's blocks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Placed {
    pub path: String,
    pub length: u64,
    pub root: Option<Hash>,
    /// The piece number of the file's first block.
    pub first: u32,
    pub blocks: u32,
}

impl Placed {
    /// The length of one of the file's blocks: 16 KiB except, usually, the last.
    pub fn block_len(&self, block: u32) -> usize {
        let start = block as u64 * BLOCK_SIZE as u64;
        (self.length - start).min(BLOCK_SIZE as u64) as usize
    }

    pub fn height(&self) -> u32 {
        merkle::height(self.blocks as u64)
    }
}

/// The snapshot's blocks numbered as BitTorrent v2 numbers pieces: files in
/// file-tree order (each directory's entries sorted by name), every file
/// starting on a new piece, empty files taking none. With 16 KiB pieces a
/// piece is a block, so this is what turns "block 3 of this file" into the
/// number peers use.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layout {
    pub files: Vec<Placed>,
    pub pieces: u32,
    by_path: HashMap<String, usize>,
    by_root: HashMap<Hash, usize>,
}

impl Layout {
    /// `None` if the snapshot has more blocks than piece numbers can count
    /// (2^32, about 64 TiB).
    pub fn new(manifest: &Manifest) -> Option<Layout> {
        // Tree order compares paths a component at a time, which is not the
        // order of the joined strings ("a/b" comes before "a.b").
        let mut entries: Vec<(&String, &FileEntry)> = manifest.files.iter().collect();
        entries.sort_by(|a, b| a.0.split('/').cmp(b.0.split('/')));
        let mut files = Vec::with_capacity(entries.len());
        let mut next = 0u64;
        for (path, file) in entries {
            let blocks = file.length.div_ceil(BLOCK_SIZE as u64);
            if next + blocks > u32::MAX as u64 {
                return None;
            }
            files.push(Placed {
                path: path.clone(),
                length: file.length,
                root: file.root,
                first: next as u32,
                blocks: blocks as u32,
            });
            next += blocks;
        }
        let by_path = files
            .iter()
            .enumerate()
            .map(|(i, f)| (f.path.clone(), i))
            .collect();
        let mut by_root = HashMap::new();
        for (i, f) in files.iter().enumerate() {
            if let Some(root) = f.root {
                // Identical files share a root; either copy answers for it.
                by_root.entry(root).or_insert(i);
            }
        }
        Some(Layout {
            files,
            pieces: next as u32,
            by_path,
            by_root,
        })
    }

    pub fn file(&self, path: &str) -> Option<usize> {
        self.by_path.get(path).copied()
    }

    pub fn file_with_root(&self, root: &Hash) -> Option<usize> {
        self.by_root.get(root).copied()
    }

    /// Which file a piece belongs to, and which of its blocks it is.
    pub fn locate(&self, piece: u32) -> Option<(usize, u32)> {
        if piece >= self.pieces {
            return None;
        }
        // The last file starting at or before the piece; empty files share
        // a start with the file after them and are skipped by `blocks`.
        let mut i = self.files.partition_point(|f| f.first <= piece) - 1;
        while self.files[i].blocks == 0 {
            i -= 1;
        }
        Some((i, piece - self.files[i].first))
    }

    pub fn piece_len(&self, piece: u32) -> Option<usize> {
        self.locate(piece)
            .map(|(file, block)| self.files[file].block_len(block))
    }
}

/// What publishing one file takes: its manifest entry and its leaf layer (the
/// concatenated hashes of its blocks).
pub fn describe(data: &[u8]) -> (FileEntry, Vec<u8>) {
    let leaves = merkle::leaves(data);
    let entry = FileEntry {
        length: data.len() as u64,
        root: merkle::root_of(&leaves),
    };
    (entry, leaves.concat())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Manifest {
        let files = [
            ("a.parquet", 1000usize),
            ("daily/2026.parquet", 40_000),
            ("daily/empty", 0),
        ]
        .into_iter()
        .map(|(path, len)| (path.to_string(), describe(&vec![3u8; len]).0))
        .collect();
        Manifest {
            name: "index".into(),
            files,
        }
    }

    #[test]
    fn decoding_inverts_encoding() {
        let m = sample();
        assert_eq!(Manifest::decode(&m.encode()).unwrap(), m);
    }

    #[test]
    fn the_encoding_is_a_v2_info_dictionary() {
        let m = Manifest {
            name: "n".into(),
            files: BTreeMap::from([("d/f".to_string(), describe(b"hello").0)]),
        };
        let root: Hash = Sha256::digest(b"hello").into();
        let want = [
            &b"d9:file treed1:dd1:fd0:d6:lengthi5e11:pieces root32:"[..],
            &root,
            b"eeee12:meta versioni2e4:name1:n12:piece lengthi16384ee",
        ]
        .concat();
        assert_eq!(m.encode(), want);
        assert_eq!(m.id(), <Hash>::from(Sha256::digest(&want)));
    }

    #[test]
    fn refuses_paths_that_escape() {
        for name in ["..", ".", "a/b", ""] {
            let mut tree = BTreeMap::new();
            let leaf = Value::Dict(BTreeMap::from([(b"length".to_vec(), Value::Int(0))]));
            tree.insert(
                name.as_bytes().to_vec(),
                Value::Dict(BTreeMap::from([(Vec::new(), leaf)])),
            );
            let encoded = Value::Dict(BTreeMap::from([
                (b"file tree".to_vec(), Value::Dict(tree)),
                (b"meta version".to_vec(), Value::Int(2)),
                (b"name".to_vec(), Value::bytes("n")),
                (b"piece length".to_vec(), Value::Int(16384)),
            ]))
            .encode();
            assert!(Manifest::decode(&encoded).is_err(), "{name:?}");
        }
    }

    #[test]
    fn refuses_other_piece_lengths() {
        let bytes = sample().encode();
        let at = bytes.windows(6).position(|w| w == b"i16384").unwrap();
        let mut other = bytes;
        other[at..at + 6].copy_from_slice(b"i32768");
        assert!(Manifest::decode(&other).is_err());
    }

    #[test]
    fn pieces_are_numbered_in_tree_order_with_each_file_aligned() {
        let files = [
            ("a.b", 5usize),
            ("a/z", 2 * BLOCK_SIZE + 1),
            ("a/empty", 0),
            ("b", BLOCK_SIZE),
        ]
        .into_iter()
        .map(|(path, len)| (path.to_string(), describe(&vec![9u8; len]).0))
        .collect();
        let layout = Layout::new(&Manifest {
            name: "n".into(),
            files,
        })
        .unwrap();
        let order: Vec<(&str, u32, u32)> = layout
            .files
            .iter()
            .map(|f| (f.path.as_str(), f.first, f.blocks))
            .collect();
        // The directory "a" sorts before the file "a.b", though "a.b" < "a/".
        assert_eq!(
            order,
            [("a/empty", 0, 0), ("a/z", 0, 3), ("a.b", 3, 1), ("b", 4, 1)]
        );
        assert_eq!(layout.pieces, 5);
        assert_eq!(layout.locate(0), Some((1, 0)));
        assert_eq!(layout.locate(2), Some((1, 2)));
        assert_eq!(layout.locate(3), Some((2, 0)));
        assert_eq!(layout.locate(5), None);
        assert_eq!(layout.piece_len(2), Some(1));
        assert_eq!(layout.piece_len(3), Some(5));
        assert_eq!(layout.piece_len(4), Some(BLOCK_SIZE));
        assert_eq!(layout.file("a.b"), Some(2));
    }
}
