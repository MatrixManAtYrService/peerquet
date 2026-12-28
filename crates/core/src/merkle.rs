//! A file's identity: the root of a SHA-256 merkle tree over its 16 KiB
//! blocks, built the way BitTorrent v2 (BEP 52) builds a file's "pieces root",
//! so a v2 torrent can later be made from our hashes without rehashing.
//!
//! The leaves are the hashes of the file's blocks (the last one hashed at its
//! real length); the leaf layer is padded with all-zero hashes to a power of
//! two; each parent is the hash of its two children.

use sha2::{Digest, Sha256};

pub const BLOCK_SIZE: usize = 16 * 1024;
pub type Hash = [u8; 32];

/// The hash of each block of `data`, in order. Empty for an empty file.
pub fn leaves(data: &[u8]) -> Vec<Hash> {
    data.chunks(BLOCK_SIZE)
        .map(|b| Sha256::digest(b).into())
        .collect()
}

fn parent(left: &Hash, right: &Hash) -> Hash {
    let mut h = Sha256::new();
    h.update(left);
    h.update(right);
    h.finalize().into()
}

/// The root over a layer of leaf hashes; `None` when there are none (BEP 52
/// gives an empty file no root).
pub fn root_of(leaves: &[Hash]) -> Option<Hash> {
    if leaves.is_empty() {
        return None;
    }
    let mut layer = leaves.to_vec();
    layer.resize(leaves.len().next_power_of_two(), [0; 32]);
    while layer.len() > 1 {
        layer = layer.chunks(2).map(|p| parent(&p[0], &p[1])).collect();
    }
    Some(layer[0])
}

/// The root of a whole file held in memory.
pub fn root(data: &[u8]) -> Option<Hash> {
    root_of(&leaves(data))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sha(data: &[u8]) -> Hash {
        Sha256::digest(data).into()
    }

    #[test]
    fn empty_file_has_no_root() {
        assert_eq!(root(&[]), None);
    }

    #[test]
    fn a_file_of_one_block_is_its_own_hash() {
        let data = vec![7u8; 1000];
        assert_eq!(root(&data), Some(sha(&data)));
        let full = vec![7u8; BLOCK_SIZE];
        assert_eq!(root(&full), Some(sha(&full)));
    }

    #[test]
    fn two_blocks_hash_pairwise() {
        let data: Vec<u8> = (0..BLOCK_SIZE + 5).map(|i| i as u8).collect();
        let want = parent(&sha(&data[..BLOCK_SIZE]), &sha(&data[BLOCK_SIZE..]));
        assert_eq!(root(&data), Some(want));
    }

    #[test]
    fn three_blocks_pad_with_a_zero_hash() {
        let data: Vec<u8> = (0..2 * BLOCK_SIZE + 1).map(|i| (i % 251) as u8).collect();
        let l = leaves(&data);
        assert_eq!(l.len(), 3);
        let want = parent(&parent(&l[0], &l[1]), &parent(&l[2], &[0; 32]));
        assert_eq!(root(&data), Some(want));
    }
}
