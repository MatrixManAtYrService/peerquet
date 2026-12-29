//! `peerquet manifest <dir>`: describes a folder of files so readers can
//! check what they fetch from it. The files stay where they are; beside them
//! goes
//!
//! ```text
//! .peerquet/manifest             every file's path, length and merkle root
//! .peerquet/hashes/<root hex>    each file's block hashes
//! .peerquet/id                   the manifest's id in hex: what a reader is given
//! .peerquet/<name>.torrent       the same as a BitTorrent v2 torrent
//! ```

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Read;
use std::path::Path;

use anyhow::{Context, Result, bail};
use peerquet_core::bencode::Value;
use peerquet_core::manifest::{FileEntry, Manifest};
use peerquet_core::merkle::{self, BLOCK_SIZE, Hash};
use peerquet_store::verified::{MANIFEST_PATH, hashes_path, hex};
use sha2::{Digest, Sha256};

pub struct Published {
    pub manifest: Manifest,
    pub id: Hash,
}

/// A file's block hashes, read a block at a time so its size doesn't matter.
fn leaves(path: &Path) -> Result<(u64, Vec<Hash>)> {
    let mut file = File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let (mut length, mut leaves) = (0u64, Vec::new());
    let mut block = vec![0; BLOCK_SIZE];
    loop {
        // A short read isn't the end of the file; fill the block or reach it.
        let mut filled = 0;
        while filled < BLOCK_SIZE {
            match file.read(&mut block[filled..])? {
                0 => break,
                n => filled += n,
            }
        }
        if filled == 0 {
            break;
        }
        leaves.push(Sha256::digest(&block[..filled]).into());
        length += filled as u64;
        if filled < BLOCK_SIZE {
            break;
        }
    }
    Ok((length, leaves))
}

/// Every file under `dir` by its `/`-joined path, leaving out `.peerquet`.
fn walk(dir: &Path, prefix: &str, out: &mut Vec<String>) -> Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let Ok(name) = entry.file_name().into_string() else {
            bail!("{:?}: not a UTF-8 name", entry.path())
        };
        if prefix.is_empty() && name == ".peerquet" {
            continue;
        }
        let path = if prefix.is_empty() {
            name
        } else {
            format!("{prefix}/{name}")
        };
        // Follows symlinks: a linked file is published as the file it names.
        if fs::metadata(entry.path())?.is_dir() {
            walk(&entry.path(), &path, out)?;
        } else {
            out.push(path);
        }
    }
    Ok(())
}

pub fn publish(dir: &Path, name: Option<String>) -> Result<Published> {
    let name = match name {
        Some(name) => name,
        None => {
            let dir = dir
                .canonicalize()
                .with_context(|| format!("{}", dir.display()))?;
            dir.file_name()
                .and_then(|n| n.to_str())
                .context("the folder has no usable name; pass --name")?
                .to_string()
        }
    };
    let mut paths = Vec::new();
    walk(dir, "", &mut paths)?;

    let hashes_dir = dir.join(".peerquet/hashes");
    fs::create_dir_all(&hashes_dir)?;
    let mut files = BTreeMap::new();
    let mut layers = BTreeMap::new();
    for path in paths {
        let (length, leaves) = leaves(&dir.join(&path))?;
        let root = merkle::root_of(&leaves);
        if let Some(root) = root {
            layers.insert(root, leaves.concat());
        }
        files.insert(path, FileEntry { length, root });
    }
    for (root, layer) in &layers {
        fs::write(dir.join(hashes_path(root)), layer)?;
    }
    // Hashes of files that have changed or gone.
    for entry in fs::read_dir(&hashes_dir)? {
        let entry = entry?;
        if !layers
            .keys()
            .any(|root| entry.file_name().to_str() == Some(&hex(root)))
        {
            fs::remove_file(entry.path())?;
        }
    }

    let manifest = Manifest { name, files };
    let encoded = manifest.encode();
    // Written last and by rename, so a reader never finds a manifest whose
    // hashes aren't there yet.
    let tmp = dir.join(".peerquet/manifest.tmp");
    fs::write(&tmp, &encoded)?;
    fs::rename(&tmp, dir.join(MANIFEST_PATH))?;
    let id = Manifest::id_of(&encoded);
    fs::write(dir.join(".peerquet/id"), format!("{}\n", hex(&id)))?;

    // A v2 torrent carries a piece layer only for files of more than one piece.
    let piece_layers = layers
        .into_iter()
        .filter(|(_, layer)| layer.len() > 32)
        .map(|(root, layer)| (root.to_vec(), Value::Bytes(layer)))
        .collect();
    let torrent = Value::Dict(BTreeMap::from([
        (
            b"info".to_vec(),
            Value::decode(&encoded).expect("our own encoding"),
        ),
        (b"piece layers".to_vec(), Value::Dict(piece_layers)),
    ]));
    for entry in fs::read_dir(dir.join(".peerquet"))? {
        let entry = entry?;
        if entry.path().extension().is_some_and(|e| e == "torrent") {
            fs::remove_file(entry.path())?;
        }
    }
    fs::write(
        dir.join(format!(".peerquet/{}.torrent", manifest.name)),
        torrent.encode(),
    )?;
    Ok(Published { manifest, id })
}
