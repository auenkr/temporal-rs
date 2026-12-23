//! A bit set stored as 64-bit words, the form in which draining partitions are persisted.

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BitSet(pub Vec<u64>);

fn position(bit: i32) -> Option<(usize, u64)> {
    let bit = usize::try_from(bit).ok()?;
    Some((bit / 64, 1 << (bit % 64)))
}

impl BitSet {
    /// One more than the index of the highest set bit.
    pub fn len(&self) -> i32 {
        match self.0.split_last() {
            Some((last, rest)) => (64 - last.leading_zeros() as usize + rest.len() * 64) as i32,
            None => 0,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn get(&self, bit: i32) -> bool {
        position(bit).is_some_and(|(word, mask)| self.0.get(word).is_some_and(|w| w & mask != 0))
    }

    pub fn set(&mut self, bit: i32) {
        if let Some((word, mask)) = position(bit) {
            if self.0.len() <= word {
                self.0.resize(word + 1, 0);
            }
            self.0[word] |= mask;
        }
    }

    /// Clears a bit and drops trailing empty words.
    pub fn clear(&mut self, bit: i32) {
        let Some((word, mask)) = position(bit) else {
            return;
        };
        let Some(w) = self.0.get_mut(word) else {
            return;
        };
        *w &= !mask;
        while self.0.last() == Some(&0) {
            self.0.pop();
        }
    }

    pub fn union(&self, other: &Self) -> Self {
        let (long, short) = if self.0.len() < other.0.len() {
            (other, self)
        } else {
            (self, other)
        };
        let mut out = long.clone();
        for (o, s) in out.0.iter_mut().zip(&short.0) {
            *o |= s;
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn union() {
        let a = BitSet(vec![0b0101]);
        let b = BitSet(vec![0b0011, 1]);
        assert_eq!(a.union(&b), BitSet(vec![0b0111, 1]));
        assert_eq!(b.union(&a), BitSet(vec![0b0111, 1]));
        assert_eq!(a.union(&BitSet::default()), a);
        assert_eq!(BitSet::default().union(&a), a);
        assert!(BitSet::default().union(&BitSet::default()).0.is_empty());
    }

    #[test]
    fn set_get_clear() {
        let mut bs = BitSet::default();
        assert_eq!(bs.len(), 0);
        assert!(!bs.get(0));

        bs.set(0);
        assert_eq!(bs, BitSet(vec![1]));
        assert_eq!(bs.len(), 1);
        assert!(bs.get(0));
        assert!(!bs.get(1));

        bs.set(5);
        assert_eq!(bs, BitSet(vec![0b100001]));
        assert_eq!(bs.len(), 6);
        assert!(bs.get(5));
        assert!(!bs.get(4));

        // A bit in the second word.
        bs.set(64);
        assert_eq!(bs, BitSet(vec![0b100001, 1]));
        assert_eq!(bs.len(), 65);
        assert!(bs.get(64));
        assert!(!bs.get(65));

        // A bit at the word boundary.
        bs.set(63);
        assert_eq!(bs, BitSet(vec![0b100001 | (1 << 63), 1]));
        assert_eq!(bs.len(), 65);

        // Clearing the high bit drops the empty word.
        bs.clear(64);
        assert_eq!(bs, BitSet(vec![0b100001 | (1 << 63)]));
        assert_eq!(bs.len(), 64);
        assert!(!bs.get(64));

        bs.clear(63);
        bs.clear(5);
        bs.clear(0);
        assert!(bs.0.is_empty());
        assert_eq!(bs.len(), 0);
        assert!(!bs.get(0));

        bs.clear(999);
        assert!(bs.0.is_empty());
    }
}
