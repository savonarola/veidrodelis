// Submodule definitions
pub mod bytes;
mod database;
mod hashes;
mod lists;
pub mod lua;
mod sets;
mod strings;
pub mod types;
pub mod zset_index;
pub mod zsets;

// Re-export public types
pub use bytes::Bytes;
pub(crate) use strings::BitfieldWrite;
pub use types::{StorageValue, ZAddOption};
pub use zset_index::Score;
pub use zsets::Aggregate;

use std::collections::BTreeMap;
use std::sync::mpsc;

use database::Database;
type Databases = BTreeMap<u64, Database>;

#[derive(Clone, Copy)]
pub(crate) struct ReadDb<'a>(Option<&'a Database>);

impl<'a> ReadDb<'a> {
    pub fn get(self, key: &[u8]) -> Result<Option<&'a std::sync::Arc<Vec<u8>>>, &'static str> {
        match self.0.and_then(|db| db.get(key)) {
            Some(StorageValue::String(value)) => Ok(Some(value)),
            None => Ok(None),
            _ => Err("WRONGTYPE Operation against a key holding the wrong kind of value"),
        }
    }

    pub fn hash(self, key: &[u8]) -> Result<Option<&'a database::Fields>, &'static str> {
        match self.0.and_then(|db| db.get(key)) {
            Some(StorageValue::Hash(hash)) => Ok(Some(hash)),
            None => Ok(None),
            _ => Err("WRONGTYPE Operation against a key holding the wrong kind of value"),
        }
    }
}

fn repeated_sample_size(count: i64) -> Result<usize, &'static str> {
    let size = count.unsigned_abs();
    if size > 1_000_000 {
        return Err("random sample exceeds one million entries");
    }
    Ok(size as usize)
}

fn rank_range(len: usize, start: i64, stop: i64) -> Option<(usize, usize)> {
    let len = len as i64;
    let absolute = |index| if index < 0 { len + index } else { index };
    let start = absolute(start).max(0);
    let stop = absolute(stop).min(len - 1);
    (start <= stop).then_some((start as usize, stop as usize))
}

/// Inner storage structure
pub struct StorageInner {
    pub(crate) diverged: bool,
    pub(crate) instruction_blocks: u64,
    pub(crate) map: Databases,
    drop_queue: Option<mpsc::Sender<Databases>>,
}

impl Drop for StorageInner {
    fn drop(&mut self) {
        // A reader may still hold the old storage after a snapshot swap.
        // Release its dataset only when the last resource reference is gone.
        let databases = std::mem::take(&mut self.map);
        self.retire_databases(databases);
    }
}

impl StorageInner {
    pub(crate) fn read_db(&self, db: u64) -> ReadDb<'_> {
        ReadDb(self.map.get(&db))
    }

    fn retire_databases(&mut self, databases: Databases) {
        if databases.is_empty() {
            return;
        }
        let queue = self.drop_queue.get_or_insert_with(|| {
            let (sender, receiver) = mpsc::channel::<Databases>();
            let _ = std::thread::Builder::new()
                .name("vdr-storage-drop".into())
                .spawn(move || {
                    for databases in receiver {
                        drop(databases);
                    }
                });
            sender
        });
        let _ = queue.send(databases);
    }

    pub fn new(instructions: u64) -> Self {
        StorageInner {
            diverged: false,
            map: BTreeMap::new(),
            drop_queue: None,
            instruction_blocks: instructions.div_ceil(10_000),
        }
    }

    /// Get the first (minimum) keys in the database.
    /// Returns up to count keys.
    pub fn first(&self, db: u64, count: usize) -> Vec<Bytes> {
        if count == 0 {
            return Vec::new();
        }

        let Some(db_map) = self.map.get(&db) else {
            return Vec::new();
        };

        db_map.keys().iter().take(count).cloned().collect()
    }

    /// Get the last (maximum) keys in the database in reverse order.
    /// Returns up to count keys.
    pub fn last(&self, db: u64, count: usize) -> Vec<Bytes> {
        if count == 0 {
            return Vec::new();
        }

        let Some(db_map) = self.map.get(&db) else {
            return Vec::new();
        };

        db_map.keys().iter().rev().take(count).cloned().collect()
    }

    /// Get the next keys after the given key in the database.
    /// Returns up to count keys.
    pub fn next(&self, db: u64, key: &[u8], count: usize) -> Vec<Bytes> {
        use std::ops::Bound;

        if count == 0 {
            return Vec::new();
        }

        let Some(db_map) = self.map.get(&db) else {
            return Vec::new();
        };

        db_map
            .keys()
            .range::<[u8], _>((Bound::Excluded(key), Bound::Unbounded))
            .take(count)
            .cloned()
            .collect()
    }

    /// Get the previous keys before the given key in the database in reverse order.
    /// Returns up to count keys.
    pub fn prev(&self, db: u64, key: &[u8], count: usize) -> Vec<Bytes> {
        use std::ops::Bound;

        if count == 0 {
            return Vec::new();
        }

        let Some(db_map) = self.map.get(&db) else {
            return Vec::new();
        };

        db_map
            .keys()
            .range::<[u8], _>((Bound::Unbounded, Bound::Excluded(key)))
            .rev()
            .take(count)
            .cloned()
            .collect()
    }
}
