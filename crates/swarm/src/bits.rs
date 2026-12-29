//! A set of piece numbers, stored the way a `bitfield` message carries it:
//! piece 0 is the top bit of the first byte.

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Bits {
    bytes: Vec<u8>,
    len: u32,
    count: u32,
}

impl Bits {
    pub fn new(len: u32) -> Self {
        Bits {
            bytes: vec![0; (len as usize).div_ceil(8)],
            len,
            count: 0,
        }
    }

    pub fn full(len: u32) -> Self {
        let mut bits = Bits::new(len);
        (0..len).for_each(|i| bits.set(i));
        bits
    }

    /// From a peer's bitfield, which must be exactly long enough for `len`
    /// pieces. Spare bits in the last byte are dropped.
    pub fn from_bytes(bytes: &[u8], len: u32) -> Option<Self> {
        if bytes.len() != (len as usize).div_ceil(8) {
            return None;
        }
        let mut bits = Bits {
            bytes: bytes.to_vec(),
            len,
            count: 0,
        };
        if !len.is_multiple_of(8) {
            *bits.bytes.last_mut().unwrap() &= 0xffu8 << (8 - len % 8);
        }
        bits.count = bits.bytes.iter().map(|b| b.count_ones()).sum();
        Some(bits)
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn get(&self, i: u32) -> bool {
        i < self.len && self.bytes[i as usize / 8] & (0x80 >> (i % 8)) != 0
    }

    pub fn set(&mut self, i: u32) {
        if i < self.len && !self.get(i) {
            self.bytes[i as usize / 8] |= 0x80 >> (i % 8);
            self.count += 1;
        }
    }

    pub fn clear(&mut self, i: u32) {
        if self.get(i) {
            self.bytes[i as usize / 8] &= !(0x80 >> (i % 8));
            self.count -= 1;
        }
    }

    pub fn count(&self) -> u32 {
        self.count
    }

    pub fn is_full(&self) -> bool {
        self.count == self.len
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bits_are_numbered_from_the_top_of_each_byte() {
        let mut bits = Bits::new(10);
        bits.set(0);
        bits.set(9);
        bits.set(9);
        bits.set(10); // out of range: ignored
        assert_eq!(bits.as_bytes(), [0x80, 0x40]);
        assert_eq!(bits.count(), 2);
        assert!(bits.get(9) && !bits.get(8) && !bits.get(10));
        bits.clear(0);
        assert_eq!(bits.count(), 1);
        assert!(Bits::full(10).is_full());
        assert_eq!(Bits::full(10).as_bytes(), [0xff, 0xc0]);
    }

    #[test]
    fn a_peers_bitfield_must_be_the_right_length() {
        assert!(Bits::from_bytes(&[0xff], 10).is_none());
        assert!(Bits::from_bytes(&[0xff, 0, 0], 10).is_none());
        let bits = Bits::from_bytes(&[0xff, 0xff], 10).unwrap();
        assert_eq!(bits.count(), 10);
        assert_eq!(bits.as_bytes(), [0xff, 0xc0]);
    }
}
