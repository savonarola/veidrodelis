use super::Bytes;
use std::ops::Bound::{self, Excluded, Included, Unbounded};

pub(crate) struct LexRange {
    pub min: Bound<Bytes>,
    pub max: Bound<Bytes>,
}

impl Default for LexRange {
    fn default() -> Self {
        Self {
            min: Unbounded,
            max: Unbounded,
        }
    }
}

impl LexRange {
    pub fn prefix(prefix: &[u8]) -> Self {
        let max = match prefix.iter().rposition(|&b| b != 255) {
            Some(i) => {
                let mut upper = prefix[..=i].to_vec();
                upper[i] += 1;
                Excluded(Bytes::new(&upper))
            }
            None => Unbounded,
        };
        Self {
            min: Included(Bytes::new(prefix)),
            max,
        }
    }

    pub fn bounds<'a>(
        &'a self,
        cursor: Option<&'a [u8]>,
        reverse: bool,
    ) -> (Bound<&'a [u8]>, Bound<&'a [u8]>) {
        let mut min = self.min.as_ref().map(Bytes::as_slice);
        let mut max = self.max.as_ref().map(Bytes::as_slice);
        if let Some(key) = cursor {
            if reverse {
                if !matches!(max, Included(end) | Excluded(end) if end < key) {
                    max = Excluded(key);
                }
            } else if !matches!(min, Included(start) | Excluded(start) if start > key) {
                min = Excluded(key);
            }
        }
        // B-tree ranges panic on inverted bounds or equal excluded endpoints.
        match (min, max) {
            (Included(a), Included(b)) if a <= b => (min, max),
            (Included(a) | Excluded(a), Included(b) | Excluded(b)) if a >= b => {
                (Included(b""), Excluded(b""))
            }
            _ => (min, max),
        }
    }
}

pub(super) fn page<I: DoubleEndedIterator>(iter: I, reverse: bool, count: usize) -> Vec<I::Item> {
    if reverse {
        iter.rev().take(count).collect()
    } else {
        iter.take(count).collect()
    }
}
