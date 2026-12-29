//! What peers say to each other: the BitTorrent peer protocol, as much of it
//! as reading a snapshot takes.
//!
//! - BEP 3: the handshake, `have`/`bitfield`, `request`/`piece`/`cancel`, and
//!   the choke and interest messages.
//! - BEP 6 (fast extension): `have all`, `have none`, and `reject`, so a peer
//!   can say no rather than leave a request to time out.
//! - BEP 52: `hash request`/`hashes`/`hash reject`, which carry a run of a
//!   file's block hashes with a proof to its root.
//! - BEP 10 and BEP 9: extension messages, and `ut_metadata` over them, which
//!   carries the manifest (BitTorrent's "info dictionary") in 16 KiB pieces.
//!
//! A connection is a byte stream: a 68-byte handshake, then messages, each a
//! 4-byte big-endian length followed by that many bytes. Message boundaries
//! need not line up with whatever chunks the transport delivers.

use std::collections::BTreeMap;

use crate::bencode::Value;
use crate::merkle::Hash;

const PROTOCOL: &[u8; 19] = b"BitTorrent protocol";
pub const HANDSHAKE_LEN: usize = 68;

/// The largest message accepted. The big ones are bitfields: a bit per
/// 16 KiB block, so this allows snapshots up to a terabyte.
pub const MAX_MESSAGE: usize = 8 << 20;

/// The extension id this code asks peers to use for `ut_metadata`.
pub const UT_METADATA: u8 = 1;
/// The manifest travels in pieces of this size (BEP 9).
pub const METADATA_PIECE: usize = 16 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Handshake {
    pub reserved: [u8; 8],
    /// The manifest id cut to 20 bytes, as BEP 52 has v2 peers do.
    pub info_hash: [u8; 20],
    pub peer_id: [u8; 20],
}

impl Handshake {
    /// A handshake announcing everything this code speaks.
    pub fn new(info_hash: [u8; 20], peer_id: [u8; 20]) -> Self {
        let mut reserved = [0; 8];
        reserved[5] |= 0x10; // extension messages (BEP 10)
        reserved[7] |= 0x04; // fast extension (BEP 6)
        reserved[7] |= 0x10; // v2 (BEP 52)
        Handshake {
            reserved,
            info_hash,
            peer_id,
        }
    }

    pub fn extensions(&self) -> bool {
        self.reserved[5] & 0x10 != 0
    }

    pub fn fast(&self) -> bool {
        self.reserved[7] & 0x04 != 0
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(HANDSHAKE_LEN);
        out.push(PROTOCOL.len() as u8);
        out.extend(PROTOCOL);
        out.extend(self.reserved);
        out.extend(self.info_hash);
        out.extend(self.peer_id);
        out
    }
}

/// Which hashes a hash message is about: `length` hashes of the file's leaf
/// layer (`base` 0) starting at `index`, with uncles for `proof_layers`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HashSpan {
    pub root: Hash,
    pub base: u32,
    pub index: u32,
    pub length: u32,
    pub proof_layers: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    KeepAlive,
    Choke,
    Unchoke,
    Interested,
    NotInterested,
    Have(u32),
    Bitfield(Vec<u8>),
    Request {
        piece: u32,
        begin: u32,
        length: u32,
    },
    Piece {
        piece: u32,
        begin: u32,
        data: Vec<u8>,
    },
    Cancel {
        piece: u32,
        begin: u32,
        length: u32,
    },
    HaveAll,
    HaveNone,
    Reject {
        piece: u32,
        begin: u32,
        length: u32,
    },
    Extended {
        id: u8,
        payload: Vec<u8>,
    },
    HashRequest(HashSpan),
    Hashes(HashSpan, Vec<Hash>),
    HashReject(HashSpan),
    /// A message this code has no use for; skipped.
    Unknown(u8),
}

fn put(out: &mut Vec<u8>, n: u32) {
    out.extend(n.to_be_bytes());
}

fn put_span(out: &mut Vec<u8>, s: &HashSpan) {
    out.extend(s.root);
    for n in [s.base, s.index, s.length, s.proof_layers] {
        put(out, n);
    }
}

impl Message {
    /// The message with its length prefix, ready to send.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = vec![0; 4];
        match self {
            Message::KeepAlive => {}
            Message::Choke => out.push(0),
            Message::Unchoke => out.push(1),
            Message::Interested => out.push(2),
            Message::NotInterested => out.push(3),
            Message::Have(piece) => {
                out.push(4);
                put(&mut out, *piece);
            }
            Message::Bitfield(bits) => {
                out.push(5);
                out.extend(bits);
            }
            Message::Request {
                piece,
                begin,
                length,
            }
            | Message::Cancel {
                piece,
                begin,
                length,
            }
            | Message::Reject {
                piece,
                begin,
                length,
            } => {
                out.push(match self {
                    Message::Request { .. } => 6,
                    Message::Cancel { .. } => 8,
                    _ => 16,
                });
                for n in [*piece, *begin, *length] {
                    put(&mut out, n);
                }
            }
            Message::Piece { piece, begin, data } => {
                out.push(7);
                put(&mut out, *piece);
                put(&mut out, *begin);
                out.extend(data);
            }
            Message::HaveAll => out.push(14),
            Message::HaveNone => out.push(15),
            Message::Extended { id, payload } => {
                out.push(20);
                out.push(*id);
                out.extend(payload);
            }
            Message::HashRequest(span) => {
                out.push(21);
                put_span(&mut out, span);
            }
            Message::Hashes(span, hashes) => {
                out.push(22);
                put_span(&mut out, span);
                hashes.iter().for_each(|h| out.extend(h));
            }
            Message::HashReject(span) => {
                out.push(23);
                put_span(&mut out, span);
            }
            Message::Unknown(id) => out.push(*id),
        }
        let len = (out.len() - 4) as u32;
        out[..4].copy_from_slice(&len.to_be_bytes());
        out
    }

    /// Decodes one message's bytes (without the length prefix).
    fn decode(body: &[u8]) -> Result<Message, Error> {
        let Some((&id, rest)) = body.split_first() else {
            return Ok(Message::KeepAlive);
        };
        let word = |i: usize| u32::from_be_bytes(rest[4 * i..4 * i + 4].try_into().unwrap());
        let sized = |n: usize| {
            if rest.len() == n {
                Ok(())
            } else {
                Err(Error("a message of the wrong length"))
            }
        };
        let triple = || sized(12).map(|()| (word(0), word(1), word(2)));
        let span = || {
            if rest.len() < 48 {
                return Err(Error("a message of the wrong length"));
            }
            let tail = &rest[32..];
            let word = |i: usize| u32::from_be_bytes(tail[4 * i..4 * i + 4].try_into().unwrap());
            Ok(HashSpan {
                root: rest[..32].try_into().unwrap(),
                base: word(0),
                index: word(1),
                length: word(2),
                proof_layers: word(3),
            })
        };
        Ok(match id {
            0 => sized(0).map(|()| Message::Choke)?,
            1 => sized(0).map(|()| Message::Unchoke)?,
            2 => sized(0).map(|()| Message::Interested)?,
            3 => sized(0).map(|()| Message::NotInterested)?,
            4 => sized(4).map(|()| Message::Have(word(0)))?,
            5 => Message::Bitfield(rest.to_vec()),
            6 => triple().map(|(piece, begin, length)| Message::Request {
                piece,
                begin,
                length,
            })?,
            7 => {
                if rest.len() < 8 {
                    return Err(Error("a message of the wrong length"));
                }
                Message::Piece {
                    piece: word(0),
                    begin: word(1),
                    data: rest[8..].to_vec(),
                }
            }
            8 => triple().map(|(piece, begin, length)| Message::Cancel {
                piece,
                begin,
                length,
            })?,
            14 => sized(0).map(|()| Message::HaveAll)?,
            15 => sized(0).map(|()| Message::HaveNone)?,
            16 => triple().map(|(piece, begin, length)| Message::Reject {
                piece,
                begin,
                length,
            })?,
            20 => {
                let Some((&id, payload)) = rest.split_first() else {
                    return Err(Error("a message of the wrong length"));
                };
                Message::Extended {
                    id,
                    payload: payload.to_vec(),
                }
            }
            21 => sized(48).and_then(|()| span()).map(Message::HashRequest)?,
            22 => {
                let span = span()?;
                if (rest.len() - 48) % 32 != 0 {
                    return Err(Error("a message of the wrong length"));
                }
                let hashes = rest[48..]
                    .chunks(32)
                    .map(|h| h.try_into().unwrap())
                    .collect();
                Message::Hashes(span, hashes)
            }
            23 => sized(48).and_then(|()| span()).map(Message::HashReject)?,
            other => Message::Unknown(other),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Error(pub &'static str);

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "bad peer message: {}", self.0)
    }
}

impl std::error::Error for Error {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    Handshake(Handshake),
    Message(Message),
}

/// Turns a connection's incoming bytes, in whatever chunks they arrive, into
/// its handshake and then its messages.
#[derive(Debug, Default)]
pub struct Decoder {
    buf: Vec<u8>,
    shaken: bool,
}

impl Decoder {
    pub fn push(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    /// The next whole frame, or `None` until more bytes arrive. After an
    /// error the stream can't be trusted to be in step; drop the connection.
    pub fn frame(&mut self) -> Result<Option<Frame>, Error> {
        if !self.shaken {
            if self.buf.len() < HANDSHAKE_LEN {
                // Refuse a stranger at the first wrong byte instead of
                // waiting for 68 of them.
                let seen = self.buf.len().min(20);
                let want = [&[19u8][..], PROTOCOL].concat();
                if self.buf[..seen] != want[..seen] {
                    return Err(Error("not a BitTorrent handshake"));
                }
                return Ok(None);
            }
            if self.buf[0] != 19 || &self.buf[1..20] != PROTOCOL {
                return Err(Error("not a BitTorrent handshake"));
            }
            let handshake = Handshake {
                reserved: self.buf[20..28].try_into().unwrap(),
                info_hash: self.buf[28..48].try_into().unwrap(),
                peer_id: self.buf[48..68].try_into().unwrap(),
            };
            self.buf.drain(..HANDSHAKE_LEN);
            self.shaken = true;
            return Ok(Some(Frame::Handshake(handshake)));
        }
        if self.buf.len() < 4 {
            return Ok(None);
        }
        let len = u32::from_be_bytes(self.buf[..4].try_into().unwrap()) as usize;
        if len > MAX_MESSAGE {
            return Err(Error("a message too long to be real"));
        }
        if self.buf.len() < 4 + len {
            return Ok(None);
        }
        let message = Message::decode(&self.buf[4..4 + len])?;
        self.buf.drain(..4 + len);
        Ok(Some(Frame::Message(message)))
    }
}

fn dict(entries: impl IntoIterator<Item = (&'static str, Value)>) -> Value {
    Value::Dict(
        entries
            .into_iter()
            .map(|(k, v)| (k.as_bytes().to_vec(), v))
            .collect::<BTreeMap<_, _>>(),
    )
}

/// The extension handshake (extended message 0): which extension ids to use
/// when writing to its sender, and how big its manifest is if it has one.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExtHandshake {
    pub ut_metadata: Option<u8>,
    pub metadata_size: Option<u64>,
}

impl ExtHandshake {
    pub fn encode(&self) -> Vec<u8> {
        let mut m = Vec::new();
        if let Some(id) = self.ut_metadata {
            m.push(("ut_metadata", Value::Int(id as i64)));
        }
        let mut top = vec![("m", dict(m)), ("v", Value::bytes("peerquet"))];
        if let Some(size) = self.metadata_size {
            top.push(("metadata_size", Value::Int(size as i64)));
        }
        dict(top).encode()
    }

    /// `None` for anything that isn't a canonical bencoded dictionary.
    pub fn decode(payload: &[u8]) -> Option<ExtHandshake> {
        let value = Value::decode(payload).ok()?;
        let top = value.as_dict()?;
        let ut_metadata = top
            .get(&b"m"[..])
            .and_then(Value::as_dict)
            .and_then(|m| m.get(&b"ut_metadata"[..]))
            .and_then(Value::as_int)
            .and_then(|id| u8::try_from(id).ok())
            .filter(|id| *id != 0);
        let metadata_size = top
            .get(&b"metadata_size"[..])
            .and_then(Value::as_int)
            .and_then(|n| u64::try_from(n).ok());
        Some(ExtHandshake {
            ut_metadata,
            metadata_size,
        })
    }
}

/// A `ut_metadata` message: asking for, giving, or refusing one 16 KiB piece
/// of the manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Metadata {
    Request {
        piece: u32,
    },
    Data {
        piece: u32,
        total_size: u64,
        data: Vec<u8>,
    },
    Reject {
        piece: u32,
    },
}

impl Metadata {
    pub fn encode(&self) -> Vec<u8> {
        let (kind, piece) = match self {
            Metadata::Request { piece } => (0, piece),
            Metadata::Data { piece, .. } => (1, piece),
            Metadata::Reject { piece } => (2, piece),
        };
        let mut entries = vec![
            ("msg_type", Value::Int(kind)),
            ("piece", Value::Int(*piece as i64)),
        ];
        if let Metadata::Data { total_size, .. } = self {
            entries.push(("total_size", Value::Int(*total_size as i64)));
        }
        let mut out = dict(entries).encode();
        if let Metadata::Data { data, .. } = self {
            out.extend(data);
        }
        out
    }

    pub fn decode(payload: &[u8]) -> Option<Metadata> {
        let (value, used) = Value::decode_prefix(payload).ok()?;
        let top = value.as_dict()?;
        let int = |key: &[u8]| top.get(key).and_then(Value::as_int);
        let piece = u32::try_from(int(b"piece")?).ok()?;
        match int(b"msg_type")? {
            0 => Some(Metadata::Request { piece }),
            1 => Some(Metadata::Data {
                piece,
                total_size: u64::try_from(int(b"total_size")?).ok()?,
                data: payload[used..].to_vec(),
            }),
            2 => Some(Metadata::Reject { piece }),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn span() -> HashSpan {
        HashSpan {
            root: [7; 32],
            base: 0,
            index: 512,
            length: 512,
            proof_layers: 3,
        }
    }

    fn every_message() -> Vec<Message> {
        vec![
            Message::KeepAlive,
            Message::Choke,
            Message::Unchoke,
            Message::Interested,
            Message::NotInterested,
            Message::Have(9),
            Message::Bitfield(vec![0xf0, 0x01]),
            Message::Request {
                piece: 1,
                begin: 0,
                length: 16384,
            },
            Message::Piece {
                piece: 1,
                begin: 0,
                data: vec![1, 2, 3],
            },
            Message::Cancel {
                piece: 1,
                begin: 0,
                length: 16384,
            },
            Message::HaveAll,
            Message::HaveNone,
            Message::Reject {
                piece: 1,
                begin: 0,
                length: 16384,
            },
            Message::Extended {
                id: 1,
                payload: b"d1:ai1ee".to_vec(),
            },
            Message::HashRequest(span()),
            Message::Hashes(span(), vec![[1; 32], [2; 32]]),
            Message::HashReject(span()),
        ]
    }

    #[test]
    fn a_stream_decodes_however_it_is_cut() {
        let hello = Handshake::new([3; 20], [4; 20]);
        let mut stream = hello.encode();
        for m in every_message() {
            stream.extend(m.encode());
        }
        let mut want = vec![Frame::Handshake(hello)];
        want.extend(every_message().into_iter().map(Frame::Message));
        for cut in [1, 2, 7, 67, 68, 69, 1000] {
            let mut decoder = Decoder::default();
            let mut got = Vec::new();
            for chunk in stream.chunks(cut) {
                decoder.push(chunk);
                while let Some(frame) = decoder.frame().unwrap() {
                    got.push(frame);
                }
            }
            assert_eq!(got, want, "cut into {cut}s");
        }
    }

    #[test]
    fn the_standard_messages_have_their_standard_bytes() {
        assert_eq!(Message::KeepAlive.encode(), [0, 0, 0, 0]);
        assert_eq!(Message::Unchoke.encode(), [0, 0, 0, 1, 1]);
        assert_eq!(Message::Have(258).encode(), [0, 0, 0, 5, 4, 0, 0, 1, 2]);
        assert_eq!(
            Message::Request {
                piece: 1,
                begin: 2,
                length: 3
            }
            .encode(),
            [0, 0, 0, 13, 6, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 3]
        );
        let hello = Handshake::new([3; 20], [4; 20]).encode();
        assert_eq!(hello.len(), 68);
        assert_eq!(&hello[..20], b"\x13BitTorrent protocol");
        assert_eq!(&hello[20..28], [0, 0, 0, 0, 0, 0x10, 0, 0x14]);
        assert_eq!(Message::HashRequest(span()).encode().len(), 4 + 1 + 48);
    }

    #[test]
    fn strangers_and_malformed_messages_are_errors() {
        let mut d = Decoder::default();
        d.push(b"GET / HTTP/1.1\r\n");
        assert!(d.frame().is_err());

        let shaken = || {
            let mut d = Decoder::default();
            d.push(&Handshake::new([0; 20], [0; 20]).encode());
            d.frame().unwrap();
            d
        };
        let mut d = shaken();
        d.push(&[0, 0, 0, 3, 4, 0, 0]); // a `have` two bytes short
        assert!(d.frame().is_err());
        let mut d = shaken();
        d.push(&[0xff, 0xff, 0xff, 0xff]);
        assert!(d.frame().is_err());
        let mut d = shaken();
        d.push(&[0, 0, 0, 2, 99, 1]);
        assert_eq!(d.frame(), Ok(Some(Frame::Message(Message::Unknown(99)))));
    }

    #[test]
    fn metadata_messages_match_bep_9() {
        assert_eq!(
            Metadata::Request { piece: 0 }.encode(),
            b"d8:msg_typei0e5:piecei0ee"
        );
        let data = Metadata::Data {
            piece: 2,
            total_size: 34256,
            data: b"xxxx".to_vec(),
        };
        assert_eq!(
            data.encode(),
            b"d8:msg_typei1e5:piecei2e10:total_sizei34256eexxxx"
        );
        for m in [
            data,
            Metadata::Request { piece: 5 },
            Metadata::Reject { piece: 5 },
        ] {
            assert_eq!(Metadata::decode(&m.encode()), Some(m));
        }
        let hello = ExtHandshake {
            ut_metadata: Some(3),
            metadata_size: Some(31235),
        };
        assert_eq!(
            hello.encode(),
            b"d1:md11:ut_metadatai3ee13:metadata_sizei31235e1:v8:peerquete"
        );
        assert_eq!(ExtHandshake::decode(&hello.encode()), Some(hello));
    }
}
