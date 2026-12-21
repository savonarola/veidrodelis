use super::{Bytes, StorageValue};
use ahash::HashMap;
use std::collections::{hash_map, BTreeSet};

pub(crate) type Database = IndexedMap<StorageValue>;
pub(crate) type Fields = IndexedMap<Bytes>;

// Point reads use the hash table. The ordered index shares key bytes and
// changes only when a key is inserted or removed.
#[derive(Clone)]
pub(crate) struct IndexedMap<V> {
    values: HashMap<Bytes, V>,
    keys: BTreeSet<Bytes>,
}

impl<V> Default for IndexedMap<V> {
    fn default() -> Self {
        Self {
            values: HashMap::default(),
            keys: BTreeSet::new(),
        }
    }
}

impl<V> IndexedMap<V> {
    pub(crate) fn can_insert_without_large_resize(&self, count: usize) -> bool {
        self.values.len() <= 1024 || self.values.capacity() - self.values.len() >= count
    }

    pub fn keys(&self) -> &BTreeSet<Bytes> {
        &self.keys
    }

    pub fn get(&self, key: &[u8]) -> Option<&V> {
        self.values.get(key)
    }

    pub fn get_mut(&mut self, key: &[u8]) -> Option<&mut V> {
        self.values.get_mut(key)
    }

    pub fn contains_key(&self, key: &[u8]) -> bool {
        self.values.contains_key(key)
    }

    pub fn remove(&mut self, key: &[u8]) -> Option<V> {
        let value = self.values.remove(key)?;
        self.keys.remove(key);
        Some(value)
    }

    pub fn insert(&mut self, key: Bytes, value: V) {
        match self.entry(key) {
            Entry::Occupied(mut entry) => {
                entry.insert(value);
            }
            Entry::Vacant(entry) => {
                entry.insert(value);
            }
        }
    }

    pub(super) fn entry(&mut self, key: Bytes) -> Entry<'_, V> {
        match self.values.entry(key) {
            hash_map::Entry::Occupied(entry) => Entry::Occupied(entry),
            hash_map::Entry::Vacant(entry) => Entry::Vacant(Vacant(entry, &mut self.keys)),
        }
    }
}

impl Fields {
    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (&Bytes, &Bytes)> {
        self.keys.iter().map(|key| (key, &self.values[key]))
    }

    pub fn range(
        &self,
        bounds: impl std::ops::RangeBounds<[u8]>,
    ) -> impl DoubleEndedIterator<Item = (&Bytes, &Bytes)> {
        self.keys
            .range::<[u8], _>(bounds)
            .map(|key| (key, &self.values[key]))
    }
}

pub(super) enum Entry<'a, V> {
    Occupied(hash_map::OccupiedEntry<'a, Bytes, V>),
    Vacant(Vacant<'a, V>),
}

impl<'a, V> Entry<'a, V> {
    pub fn or_insert_with(self, create: impl FnOnce() -> V) -> &'a mut V {
        match self {
            Self::Occupied(entry) => entry.into_mut(),
            Self::Vacant(entry) => entry.insert(create()),
        }
    }
}

pub(super) struct Vacant<'a, V>(hash_map::VacantEntry<'a, Bytes, V>, &'a mut BTreeSet<Bytes>);

impl<'a, V> Vacant<'a, V> {
    pub fn insert(self, value: V) -> &'a mut V {
        self.1.insert(self.0.key().clone());
        self.0.insert(value)
    }
}
