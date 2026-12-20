// Submodule definitions
pub mod bytes;
mod database;
mod hashes;
mod lists;
mod scan;
pub(crate) use scan::LexRange;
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
use std::sync::{mpsc, Arc, OnceLock};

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
    pub(crate) instruction_blocks: u64,
    pub(crate) map: Databases,
    drop_queue: Arc<OnceLock<mpsc::Sender<Databases>>>,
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
        let queue = self.drop_queue.get_or_init(|| {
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
            map: BTreeMap::new(),
            drop_queue: Arc::default(),
            instruction_blocks: instructions.div_ceil(10_000),
        }
    }

    pub(crate) fn empty_like(&self) -> Self {
        Self {
            map: BTreeMap::new(),
            drop_queue: self.drop_queue.clone(),
            instruction_blocks: self.instruction_blocks,
        }
    }

    pub fn key_page(
        &self,
        db: u64,
        count: usize,
        range: &crate::storage::LexRange,
        cursor: Option<&[u8]>,
        reverse: bool,
    ) -> Vec<Bytes> {
        if count == 0 {
            return Vec::new();
        }

        let Some(db_map) = self.map.get(&db) else {
            return Vec::new();
        };
        let bounds = range.bounds(cursor, reverse);
        crate::storage::scan::page(
            db_map.keys().range::<[u8], _>(bounds).cloned(),
            reverse,
            count,
        )
    }
}
