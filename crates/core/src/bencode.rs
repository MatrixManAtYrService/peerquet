//! Bencoding, BitTorrent's serialization: integers, byte strings, lists, and
//! dictionaries with byte-string keys in sorted order. A value has exactly
//! one encoding, which is what lets a hash of the bytes name the value.

use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Int(i64),
    Bytes(Vec<u8>),
    List(Vec<Value>),
    Dict(BTreeMap<Vec<u8>, Value>),
}

impl Value {
    pub fn bytes(b: impl AsRef<[u8]>) -> Value {
        Value::Bytes(b.as_ref().to_vec())
    }

    pub fn as_int(&self) -> Option<i64> {
        if let Value::Int(i) = self {
            Some(*i)
        } else {
            None
        }
    }

    pub fn as_bytes(&self) -> Option<&[u8]> {
        if let Value::Bytes(b) = self {
            Some(b)
        } else {
            None
        }
    }

    pub fn as_dict(&self) -> Option<&BTreeMap<Vec<u8>, Value>> {
        if let Value::Dict(d) = self {
            Some(d)
        } else {
            None
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.encode_into(&mut out);
        out
    }

    fn encode_into(&self, out: &mut Vec<u8>) {
        match self {
            Value::Int(i) => out.extend(format!("i{i}e").bytes()),
            Value::Bytes(b) => {
                out.extend(format!("{}:", b.len()).bytes());
                out.extend(b);
            }
            Value::List(l) => {
                out.push(b'l');
                l.iter().for_each(|v| v.encode_into(out));
                out.push(b'e');
            }
            Value::Dict(d) => {
                out.push(b'd');
                for (k, v) in d {
                    Value::bytes(k).encode_into(out);
                    v.encode_into(out);
                }
                out.push(b'e');
            }
        }
    }

    /// Decodes exactly one value spanning all of `data`. Only the canonical
    /// encoding is accepted (sorted, unrepeated keys; no leading zeros), so
    /// `decode(x)?.encode() == x`.
    pub fn decode(data: &[u8]) -> Result<Value, Error> {
        let mut p = Parser {
            data,
            at: 0,
            depth: 0,
        };
        let value = p.value()?;
        if p.at != data.len() {
            return Err(Error("bytes after the value"));
        }
        Ok(value)
    }

    /// Decodes one value from the front of `data`, also returning how many
    /// bytes it took: for messages that put raw bytes after a dictionary.
    pub fn decode_prefix(data: &[u8]) -> Result<(Value, usize), Error> {
        let mut p = Parser {
            data,
            at: 0,
            depth: 0,
        };
        let value = p.value()?;
        Ok((value, p.at))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Error(pub &'static str);

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "bad bencoding: {}", self.0)
    }
}

impl std::error::Error for Error {}

/// Deeper nesting than any real path; a bound so hostile input can't
/// overflow the stack.
const MAX_DEPTH: usize = 64;

struct Parser<'a> {
    data: &'a [u8],
    at: usize,
    depth: usize,
}

impl Parser<'_> {
    fn peek(&self) -> Result<u8, Error> {
        self.data.get(self.at).copied().ok_or(Error("ends early"))
    }

    /// A run of digits (optionally signed) up to `end`, in canonical form.
    fn number(&mut self, end: u8, signed: bool) -> Result<i64, Error> {
        let start = self.at;
        while self.peek()? != end {
            self.at += 1;
        }
        let text =
            std::str::from_utf8(&self.data[start..self.at]).map_err(|_| Error("bad number"))?;
        self.at += 1;
        let digits = text.strip_prefix('-').filter(|_| signed).unwrap_or(text);
        let canonical = !digits.is_empty()
            && digits.bytes().all(|b| b.is_ascii_digit())
            && (digits == "0" || !digits.starts_with('0'))
            && text != "-0";
        if !canonical {
            return Err(Error("bad number"));
        }
        text.parse().map_err(|_| Error("number out of range"))
    }

    fn byte_string(&mut self) -> Result<Vec<u8>, Error> {
        let len = usize::try_from(self.number(b':', false)?).map_err(|_| Error("bad length"))?;
        let end = self
            .at
            .checked_add(len)
            .filter(|e| *e <= self.data.len())
            .ok_or(Error("ends early"))?;
        let bytes = self.data[self.at..end].to_vec();
        self.at = end;
        Ok(bytes)
    }

    fn value(&mut self) -> Result<Value, Error> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return Err(Error("nested too deeply"));
        }
        let value = match self.peek()? {
            b'i' => {
                self.at += 1;
                Value::Int(self.number(b'e', true)?)
            }
            b'l' => {
                self.at += 1;
                let mut list = Vec::new();
                while self.peek()? != b'e' {
                    list.push(self.value()?);
                }
                self.at += 1;
                Value::List(list)
            }
            b'd' => {
                self.at += 1;
                let mut dict = BTreeMap::new();
                let mut last: Option<Vec<u8>> = None;
                while self.peek()? != b'e' {
                    let key = self.byte_string()?;
                    if last.as_ref().is_some_and(|l| *l >= key) {
                        return Err(Error("keys out of order"));
                    }
                    last = Some(key.clone());
                    dict.insert(key, self.value()?);
                }
                self.at += 1;
                Value::Dict(dict)
            }
            b'0'..=b'9' => Value::Bytes(self.byte_string()?),
            _ => return Err(Error("unexpected byte")),
        };
        self.depth -= 1;
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_each_kind() {
        let dict = Value::Dict(BTreeMap::from([
            (
                b"b".to_vec(),
                Value::List(vec![Value::Int(-3), Value::bytes("xy")]),
            ),
            (b"a".to_vec(), Value::Int(0)),
        ]));
        assert_eq!(dict.encode(), b"d1:ai0e1:bli-3e2:xyee");
    }

    #[test]
    fn decoding_inverts_encoding() {
        let text: &[u8] = b"d0:4:\x00\xff\x01\x021:ai0e1:bli-3e2:xye1:cd1:zleee";
        assert_eq!(Value::decode(text).unwrap().encode(), text);
    }

    #[test]
    fn rejects_what_is_not_canonical() {
        for bad in [
            &b"i03e"[..],
            b"i-0e",
            b"ie",
            b"d1:bi1e1:ai2ee",
            b"d1:ai1e1:ai2ee",
            b"5:abc",
            b"i1ei2e",
            b"l",
            b"01:a",
            b"-1:a",
            b"x",
        ] {
            assert!(
                Value::decode(bad).is_err(),
                "{:?}",
                String::from_utf8_lossy(bad)
            );
        }
    }

    #[test]
    fn deep_nesting_is_an_error_not_a_crash() {
        let deep = [vec![b'l'; 10_000], vec![b'e'; 10_000]].concat();
        assert!(Value::decode(&deep).is_err());
    }
}
