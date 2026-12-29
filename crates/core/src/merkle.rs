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

/// Splits a file's published leaf layer into hashes, having checked that it
/// is the layer for a file of `length` bytes whose root is `root`. After
/// this, each hash vouches for one block.
pub fn check_leaf_layer(layer: &[u8], length: u64, root: &Hash) -> Option<Vec<Hash>> {
    if layer.len() as u64 != length.div_ceil(BLOCK_SIZE as u64) * 32 {
        return None;
    }
    let leaves: Vec<Hash> = layer.chunks(32).map(|h| h.try_into().unwrap()).collect();
    (root_of(&leaves).as_ref() == Some(root)).then_some(leaves)
}

/// Whether `block` is the block a leaf hash vouches for.
pub fn check_block(block: &[u8], leaf: &Hash) -> bool {
    <Hash>::from(Sha256::digest(block)) == *leaf
}

/// How many layers lie above the leaves of a file of `blocks` blocks: the
/// root of a one-block file is its only leaf, at height 0.
pub fn height(blocks: u64) -> u32 {
    blocks.max(1).next_power_of_two().trailing_zeros()
}

/// Every layer of a file's tree, leaves (padded) first and the root last.
/// Whoever holds this can prove any run of leaves to someone who knows only
/// the root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tree {
    layers: Vec<Vec<Hash>>,
    /// How many leaves are real blocks rather than padding.
    blocks: usize,
}

impl Tree {
    /// `None` for no leaves.
    pub fn new(leaves: &[Hash]) -> Option<Tree> {
        if leaves.is_empty() {
            return None;
        }
        let mut layer = leaves.to_vec();
        layer.resize(leaves.len().next_power_of_two(), [0; 32]);
        let mut layers = vec![layer];
        while layers.last().unwrap().len() > 1 {
            let next = layers
                .last()
                .unwrap()
                .chunks(2)
                .map(|p| parent(&p[0], &p[1]))
                .collect();
            layers.push(next);
        }
        Some(Tree {
            layers,
            blocks: leaves.len(),
        })
    }

    pub fn root(&self) -> Hash {
        self.layers.last().unwrap()[0]
    }

    /// The real leaves, without the padding.
    pub fn leaves(&self) -> &[Hash] {
        &self.layers[0][..self.blocks]
    }

    /// The answer to a BEP 52 hash request over the leaf layer: `length`
    /// leaves starting at `index`, then one "uncle" hash per layer from the
    /// top of those leaves' own subtree towards the root, as far as
    /// `proof_layers` reaches. (Proof layers count from just above the
    /// leaves, so the first log2(length) - 1 of them, which the leaves
    /// themselves determine, add nothing.) `None` if the request is one
    /// BEP 52 forbids.
    pub fn span(&self, index: u32, length: u32, proof_layers: u32) -> Option<Vec<Hash>> {
        let (index, length) = (index as usize, length as usize);
        let top = self.layers.len() - 1;
        if length < 2
            || !length.is_power_of_two()
            || index % length != 0
            || index + length > self.layers[0].len()
        {
            return None;
        }
        let mut out = self.layers[0][index..index + length].to_vec();
        for layer in length.trailing_zeros() as usize..top {
            if layer > proof_layers as usize {
                break;
            }
            out.push(self.layers[layer][(index >> layer) ^ 1]);
        }
        Some(out)
    }
}

/// How many proof layers to ask for so that a span reaches the root.
pub fn proof_layers(height: u32) -> u32 {
    height.saturating_sub(1)
}

/// Checks a hash request's answer against the file's root: `hashes` is
/// `length` leaves starting at `index` and then every uncle up to the root
/// of a tree `height` layers tall. On success the leaves can be trusted.
pub fn check_span(root: &Hash, height: u32, index: u32, length: u32, hashes: &[Hash]) -> bool {
    let (index, length) = (index as usize, length as usize);
    if length < 2 || !length.is_power_of_two() || index % length != 0 {
        return false;
    }
    let covered = length.trailing_zeros();
    if covered > height
        || index + length > 1usize << height
        || hashes.len() != length + (height - covered) as usize
    {
        return false;
    }
    let mut layer = hashes[..length].to_vec();
    while layer.len() > 1 {
        layer = layer.chunks(2).map(|p| parent(&p[0], &p[1])).collect();
    }
    let mut node = layer[0];
    let mut at = index >> covered;
    for uncle in &hashes[length..] {
        node = if at & 1 == 0 {
            parent(&node, uncle)
        } else {
            parent(uncle, &node)
        };
        at >>= 1;
    }
    node == *root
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
    fn a_leaf_layer_is_checked_against_length_and_root() {
        let data: Vec<u8> = (0..3 * BLOCK_SIZE + 9).map(|i| (i % 253) as u8).collect();
        let layer = leaves(&data).concat();
        let root = root(&data).unwrap();
        let checked = check_leaf_layer(&layer, data.len() as u64, &root).unwrap();
        assert!(check_block(&data[BLOCK_SIZE..2 * BLOCK_SIZE], &checked[1]));
        assert!(!check_block(&data[BLOCK_SIZE..2 * BLOCK_SIZE], &checked[2]));

        let mut wrong = layer.clone();
        wrong[40] ^= 1;
        assert!(check_leaf_layer(&wrong, data.len() as u64, &root).is_none());
        assert!(check_leaf_layer(&layer[..96], data.len() as u64, &root).is_none());
        assert!(check_leaf_layer(&layer, data.len() as u64 + BLOCK_SIZE as u64, &root).is_none());
    }

    #[test]
    fn three_blocks_pad_with_a_zero_hash() {
        let data: Vec<u8> = (0..2 * BLOCK_SIZE + 1).map(|i| (i % 251) as u8).collect();
        let l = leaves(&data);
        assert_eq!(l.len(), 3);
        let want = parent(&parent(&l[0], &l[1]), &parent(&l[2], &[0; 32]));
        assert_eq!(root(&data), Some(want));
    }

    #[test]
    fn a_span_proves_its_leaves_to_the_root() {
        for blocks in [2usize, 3, 5, 8, 600, 1025] {
            let leaves: Vec<Hash> = (0..blocks).map(|i| sha(&i.to_le_bytes())).collect();
            let tree = Tree::new(&leaves).unwrap();
            let root = root_of(&leaves).unwrap();
            assert_eq!(tree.root(), root);
            assert_eq!(tree.leaves(), &leaves[..]);
            let h = height(blocks as u64);
            for length in [2u32, 4, 512] {
                if length as usize > blocks.next_power_of_two() {
                    continue;
                }
                let mut index = 0;
                while (index as usize) < blocks {
                    let span = tree.span(index, length, proof_layers(h)).unwrap();
                    assert!(check_span(&root, h, index, length, &span));
                    let mut wrong = span.clone();
                    wrong[0][0] ^= 1;
                    assert!(!check_span(&root, h, index, length, &wrong));
                    if span.len() > length as usize {
                        let mut wrong = span.clone();
                        wrong.last_mut().unwrap()[5] ^= 1;
                        assert!(!check_span(&root, h, index, length, &wrong));
                        assert!(!check_span(
                            &root,
                            h,
                            index,
                            length,
                            &span[..span.len() - 1]
                        ));
                    }
                    index += length;
                }
            }
        }
    }

    #[test]
    fn a_span_has_one_uncle_per_layer_above_its_own() {
        let leaves: Vec<Hash> = (0..8u8).map(|i| sha(&[i])).collect();
        let tree = Tree::new(&leaves).unwrap();
        // Leaves 4..6: their parent is node 2 of layer 1, so the uncles are
        // node 3 of layer 1, then node 0 of layer 2.
        let l1: Vec<Hash> = leaves.chunks(2).map(|p| parent(&p[0], &p[1])).collect();
        let l2_0 = parent(&l1[0], &l1[1]);
        assert_eq!(
            tree.span(4, 2, 2).unwrap(),
            vec![leaves[4], leaves[5], l1[3], l2_0]
        );
        // One proof layer reaches only the first uncle; none, no uncles.
        assert_eq!(tree.span(4, 2, 1).unwrap().len(), 3);
        assert_eq!(tree.span(4, 2, 0).unwrap().len(), 2);
        // Four leaves cover layer 1 themselves: proof layer 1 adds nothing.
        assert_eq!(tree.span(4, 4, 1).unwrap().len(), 4);
        assert_eq!(
            tree.span(4, 4, 2).unwrap(),
            [&leaves[4..8], &[l2_0]].concat()
        );
        for (index, length) in [(1, 2), (0, 3), (0, 1), (8, 2), (0, 16)] {
            assert!(tree.span(index, length, 9).is_none());
        }
    }
}
