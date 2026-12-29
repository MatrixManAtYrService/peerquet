//! `peerquet keygen` and `peerquet pointer`: making the small file that
//! tells readers which snapshot is current (see peerquet_core::pointer).

use std::fs;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow, bail};
use peerquet_core::pointer::{Pointer, parse_key, public_key};
use peerquet_store::verified::{hex, parse_id};

/// Writes a new secret key to `path`, readable only by its owner, and
/// returns the public key in hex. Refuses to replace a file.
pub fn keygen(path: &Path) -> Result<String> {
    let mut secret = [0u8; 32];
    getrandom::fill(&mut secret).map_err(|e| anyhow!("no randomness: {e}"))?;
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options
        .open(path)
        .with_context(|| format!("creating {}", path.display()))?;
    std::io::Write::write_all(&mut file, format!("{}\n", hex(&secret)).as_bytes())?;
    Ok(hex(&public_key(&secret)))
}

pub struct Options<'a> {
    pub trackers: Vec<String>,
    pub bases: Vec<String>,
    pub stun: Vec<String>,
    /// Default: the time now in seconds, which rises without anyone having
    /// to remember the last one.
    pub seq: Option<u64>,
    /// A file from [`keygen`], to sign with.
    pub key: Option<&'a Path>,
}

/// The pointer for the snapshot last described in `dir` (by `peerquet
/// manifest`).
pub fn pointer(dir: &Path, options: Options) -> Result<Pointer> {
    let id_path = dir.join(".peerquet/id");
    let id = fs::read_to_string(&id_path)
        .with_context(|| format!("{}: run `peerquet manifest` first", id_path.display()))?;
    let id = parse_id(&id).ok_or_else(|| anyhow!("{}: not an id", id_path.display()))?;
    let name = fs::read(dir.join(".peerquet/manifest"))
        .ok()
        .and_then(|encoded| peerquet_core::manifest::Manifest::decode(&encoded).ok())
        .map(|manifest| manifest.name);
    let seq = match options.seq {
        Some(seq) => seq,
        None => SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs(),
    };
    let mut pointer = Pointer {
        id,
        seq,
        name,
        trackers: options.trackers,
        bases: options.bases,
        stun: options.stun,
        signed: None,
    };
    if let Some(path) = options.key {
        let text = fs::read_to_string(path).with_context(|| format!("{}", path.display()))?;
        let Some(secret) = parse_key(&text) else {
            bail!("{}: not a key from `peerquet keygen`", path.display());
        };
        pointer.sign(&secret);
        if pointer.signed_bytes().len() > 1000 {
            eprintln!(
                "note: the signed part is over 1000 bytes, too big to publish as a BitTorrent mutable item"
            );
        }
    }
    Ok(pointer)
}
