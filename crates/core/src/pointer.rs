//! The pointer: a small JSON file that says which snapshot is current and
//! where to start looking for it. A page is given a pointer (from a git
//! repository, say) rather than a snapshot id, so that publishing a new
//! snapshot means changing one small file.
//!
//! ```json
//! {
//!   "peerquet": 1,
//!   "id": "<the manifest id, 64 hex digits>",
//!   "seq": 1767000000,
//!   "name": "ator-index",
//!   "trackers": ["wss://tracker.example/"],
//!   "bases": ["https://data.example/index/"],
//!   "stun": ["stun:stun.example:3478"],
//!   "key": "<ed25519 public key, 64 hex digits>",
//!   "sig": "<signature, 128 hex digits>"
//! }
//! ```
//!
//! `seq` rises with each new pointer; a reader that has seen a higher one
//! refuses a lower. `trackers`, `bases` (HTTP folders holding the files and
//! their `.peerquet/`) and `stun` are where to look, and none is trusted:
//! whatever they supply is checked against `id`.
//!
//! `key` and `sig` are optional. A pointer that reaches the page by a route
//! the publisher controls needs neither. Signed, it can come from anywhere,
//! given a page that knows the key.
//!
//! The signature is made the way BitTorrent's mutable items are (BEP 44),
//! over `3:seqi<seq>e1:v<value>`, where the value is the bencoded dictionary
//! of everything above but `peerquet`, `seq`, `key` and `sig`, plus `ih`,
//! the id cut to 20 bytes. That makes the value a BEP 46 mutable-torrent
//! pointer with extra keys, so the same key and signature could publish it
//! on the DHT (while it stays under BEP 44's 1000 bytes).

use std::collections::BTreeMap;

use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use serde_json::{Map, Value as Json, json};

use crate::bencode::Value;
use crate::merkle::Hash;

/// The format's version, in the `peerquet` field.
pub const VERSION: u64 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Pointer {
    pub id: Hash,
    pub seq: u64,
    pub name: Option<String>,
    pub trackers: Vec<String>,
    pub bases: Vec<String>,
    pub stun: Vec<String>,
    /// The public key and the signature, if it is signed.
    pub signed: Option<([u8; 32], [u8; 64])>,
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex<const N: usize>(text: &str) -> Option<[u8; N]> {
    if text.len() != 2 * N || !text.is_ascii() {
        return None;
    }
    let mut out = [0; N];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[2 * i..2 * i + 2], 16).ok()?;
    }
    Some(out)
}

/// A key as the command line and the page pass it: 64 hex digits.
pub fn parse_key(text: &str) -> Option<[u8; 32]> {
    unhex(text.trim())
}

/// The public half of a secret key.
pub fn public_key(secret: &[u8; 32]) -> [u8; 32] {
    SigningKey::from_bytes(secret).verifying_key().to_bytes()
}

impl Pointer {
    /// The bytes a signature is over.
    pub fn signed_bytes(&self) -> Vec<u8> {
        let list = |items: &[String]| Value::List(items.iter().map(Value::bytes).collect());
        let mut value: BTreeMap<Vec<u8>, Value> = BTreeMap::new();
        value.insert(b"id".to_vec(), Value::bytes(self.id));
        value.insert(b"ih".to_vec(), Value::bytes(&self.id[..20]));
        if let Some(name) = &self.name {
            value.insert(b"name".to_vec(), Value::bytes(name));
        }
        for (key, items) in [
            ("trackers", &self.trackers),
            ("bases", &self.bases),
            ("stun", &self.stun),
        ] {
            if !items.is_empty() {
                value.insert(key.as_bytes().to_vec(), list(items));
            }
        }
        let mut out = format!("3:seqi{}e1:v", self.seq).into_bytes();
        out.extend(Value::Dict(value).encode());
        out
    }

    /// Signs the pointer as it now stands; change it after and the
    /// signature no longer holds.
    pub fn sign(&mut self, secret: &[u8; 32]) {
        let key = SigningKey::from_bytes(secret);
        let signature = key.sign(&self.signed_bytes());
        self.signed = Some((key.verifying_key().to_bytes(), signature.to_bytes()));
    }

    /// Whether the pointer is signed by `key`, and says why not if not.
    pub fn verify(&self, key: &[u8; 32]) -> Result<(), String> {
        let Some((signer, signature)) = &self.signed else {
            return Err("the pointer is not signed".into());
        };
        if signer != key {
            return Err("the pointer is signed with a different key".into());
        }
        let key = VerifyingKey::from_bytes(key).map_err(|_| "not a usable key".to_string())?;
        key.verify(&self.signed_bytes(), &Signature::from_bytes(signature))
            .map_err(|_| "the pointer's signature does not match it".to_string())
    }

    pub fn to_json(&self) -> String {
        let mut out = Map::new();
        out.insert("peerquet".into(), json!(VERSION));
        out.insert("id".into(), json!(hex(&self.id)));
        out.insert("seq".into(), json!(self.seq));
        if let Some(name) = &self.name {
            out.insert("name".into(), json!(name));
        }
        out.insert("trackers".into(), json!(self.trackers));
        out.insert("bases".into(), json!(self.bases));
        if !self.stun.is_empty() {
            out.insert("stun".into(), json!(self.stun));
        }
        if let Some((key, signature)) = &self.signed {
            out.insert("key".into(), json!(hex(key)));
            out.insert("sig".into(), json!(hex(signature)));
        }
        let mut text = serde_json::to_string_pretty(&Json::Object(out)).unwrap();
        text.push('\n');
        text
    }

    /// Reads a pointer. Fields it doesn't know are ignored; a signature is
    /// read but not checked (see [`verify`](Self::verify)).
    pub fn from_json(text: &str) -> Result<Pointer, String> {
        let json: Json = serde_json::from_str(text).map_err(|e| format!("not JSON: {e}"))?;
        let object = json.as_object().ok_or("not a JSON object")?;
        match object.get("peerquet").and_then(Json::as_u64) {
            Some(VERSION) => {}
            Some(other) => return Err(format!("a version {other} pointer; this reads {VERSION}")),
            None => return Err("not a peerquet pointer".into()),
        }
        let text_of = |key: &str| object.get(key).and_then(Json::as_str);
        let list = |key: &str| -> Result<Vec<String>, String> {
            match object.get(key) {
                None => Ok(Vec::new()),
                Some(Json::Array(items)) => items
                    .iter()
                    .map(|item| item.as_str().map(str::to_string))
                    .collect::<Option<_>>()
                    .ok_or_else(|| format!("{key}: not all strings")),
                Some(_) => Err(format!("{key}: not a list")),
            }
        };
        let signed = match (text_of("key"), text_of("sig")) {
            (None, None) => None,
            (Some(key), Some(signature)) => Some((
                unhex(key).ok_or("key: not 64 hex digits")?,
                unhex(signature).ok_or("sig: not 128 hex digits")?,
            )),
            _ => return Err("a key without a signature, or a signature without a key".into()),
        };
        Ok(Pointer {
            id: text_of("id")
                .and_then(unhex)
                .ok_or("id: not 64 hex digits")?,
            seq: object
                .get("seq")
                .and_then(Json::as_u64)
                .ok_or("seq: not a whole number")?,
            name: text_of("name").map(str::to_string),
            trackers: list("trackers")?,
            bases: list("bases")?,
            stun: list("stun")?,
            signed,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Pointer {
        Pointer {
            id: [0xab; 32],
            seq: 7,
            name: Some("index".into()),
            trackers: vec!["wss://tracker.example/".into()],
            bases: vec!["https://a.example/data/".into(), "data/".into()],
            stun: vec![],
            signed: None,
        }
    }

    #[test]
    fn a_pointer_survives_being_written_and_read() {
        let mut pointer = sample();
        assert_eq!(Pointer::from_json(&pointer.to_json()).unwrap(), pointer);
        pointer.sign(&[3; 32]);
        pointer.stun.push("stun:stun.example:3478".into());
        assert_eq!(Pointer::from_json(&pointer.to_json()).unwrap(), pointer);
    }

    #[test]
    fn what_is_signed_is_a_mutable_torrent_item() {
        let bytes = sample().signed_bytes();
        let prefix = b"3:seqi7e1:v";
        assert!(bytes.starts_with(prefix));
        let value = Value::decode(&bytes[prefix.len()..]).unwrap();
        let dict = value.as_dict().unwrap();
        assert_eq!(dict[&b"ih"[..]].as_bytes().unwrap(), &[0xab; 20]);
        assert_eq!(dict[&b"id"[..]].as_bytes().unwrap(), &[0xab; 32]);
        assert!(bytes.len() < 1000);
    }

    #[test]
    fn a_signature_covers_everything_that_matters() {
        let secret = [9; 32];
        let key = public_key(&secret);
        let mut signed = sample();
        assert!(signed.verify(&key).unwrap_err().contains("not signed"));
        signed.sign(&secret);
        signed.verify(&key).unwrap();
        assert!(
            signed
                .verify(&[1; 32])
                .unwrap_err()
                .contains("different key")
        );

        let changes: [fn(&mut Pointer); 5] = [
            |p| p.id[31] ^= 1,
            |p| p.seq += 1,
            |p| p.trackers.push("wss://elsewhere.example/".into()),
            |p| p.bases.clear(),
            |p| p.name = None,
        ];
        for change in changes {
            let mut altered = signed.clone();
            change(&mut altered);
            assert!(altered.verify(&key).is_err());
            // And through the file, where a tamperer would do it.
            let reread = Pointer::from_json(&altered.to_json()).unwrap();
            assert!(reread.verify(&key).is_err());
        }
    }

    #[test]
    fn nonsense_is_refused_with_a_reason() {
        for (text, why) in [
            ("[]", "object"),
            ("{}", "not a peerquet pointer"),
            (r#"{"peerquet":2}"#, "version 2"),
            (r#"{"peerquet":1,"id":"abc","seq":1}"#, "id"),
            (
                &format!(r#"{{"peerquet":1,"id":"{}","seq":-1}}"#, "0".repeat(64)),
                "seq",
            ),
            (
                &format!(
                    r#"{{"peerquet":1,"id":"{}","seq":1,"key":"{}"}}"#,
                    "0".repeat(64),
                    "0".repeat(64)
                ),
                "without",
            ),
        ] {
            let error = Pointer::from_json(text).unwrap_err();
            assert!(error.contains(why), "{text}: {error}");
        }
    }
}
