use super::bytes::Bytes;
use super::types::StorageValue;
use crate::storage::StorageInner;
use std::collections::btree_map::Entry as BTreeEntry;
use std::sync::Arc;

#[derive(rustler::NifTuple)]
pub(crate) struct BitfieldWrite {
    increment: bool,
    signed: bool,
    width: u8,
    offset: usize,
    operand: i64,
    overflow: String,
}

impl StorageInner {
    pub fn bitop(
        &mut self,
        db: u64,
        op: &str,
        dest: &[u8],
        keys: &[&[u8]],
    ) -> Result<(), &'static str> {
        if keys.is_empty()
            || (op == "NOT" && keys.len() != 1)
            || !matches!(op, "AND" | "OR" | "NOT" | "XOR")
        {
            return Err("invalid BITOP operation or source count");
        }
        let sources = keys
            .iter()
            .map(|key| self.get(db, key))
            .collect::<Result<Vec<_>, _>>()?;
        let len = sources
            .iter()
            .flatten()
            .map(|bytes| bytes.len())
            .max()
            .unwrap_or(0);
        if len == 0 {
            self.del(db, dest);
            return Ok(());
        }
        let mut result = vec![if op == "AND" { 255 } else { 0 }; len];
        for source in sources {
            let bytes = source.as_deref().map(Vec::as_slice).unwrap_or_default();
            for (index, byte) in result.iter_mut().enumerate() {
                let src = bytes.get(index).copied().unwrap_or(0);
                *byte = match op {
                    "AND" => *byte & src,
                    "OR" => *byte | src,
                    "XOR" => *byte ^ src,
                    _ => !src,
                };
            }
        }
        self.map
            .entry(db)
            .or_default()
            .insert(Bytes::new(dest), StorageValue::String(Arc::new(result)));
        Ok(())
    }

    pub(crate) fn bitfield(
        &mut self,
        db: u64,
        key: &[u8],
        writes: Vec<BitfieldWrite>,
    ) -> Result<(), &'static str> {
        if writes.is_empty() {
            return Ok(());
        }
        let mut end = 0;
        for write in &writes {
            if write.width == 0
                || write.width > (if write.signed { 64 } else { 63 })
                || !matches!(write.overflow.as_str(), "WRAP" | "SAT" | "FAIL")
            {
                return Err("invalid BITFIELD encoding");
            }
            end = end.max(
                write
                    .offset
                    .checked_add(write.width as usize)
                    .ok_or("invalid BITFIELD offset")?,
            );
        }
        let len = end.div_ceil(8);
        let entry = self.map.entry(db).or_default().entry(Bytes::new(key));
        let mut new_value = Vec::new();
        let (bytes, vacant) = match entry {
            BTreeEntry::Occupied(entry) => match entry.into_mut() {
                StorageValue::String(value) => (Arc::make_mut(value), None),
                _ => {
                    return Err("WRONGTYPE Operation against a key holding the wrong kind of value")
                }
            },
            BTreeEntry::Vacant(entry) => (&mut new_value, Some(entry)),
        };
        if bytes.len() < len {
            bytes
                .try_reserve(len - bytes.len())
                .map_err(|_| "BITFIELD allocation failed")?;
            bytes.resize(len, 0);
        }
        for BitfieldWrite {
            increment,
            signed,
            width,
            offset: start,
            operand,
            overflow,
        } in writes
        {
            let modulus = 1_i128 << width;
            let min = if signed { -modulus / 2 } else { 0 };
            let max = min + modulus - 1;
            // Redis interprets SET operands as unsigned before it checks overflow.
            let mut value = if !increment && !signed {
                i128::from(operand as u64)
            } else {
                i128::from(operand)
            };
            if increment {
                let mut old = 0_i128;
                for bit in start..start + width as usize {
                    old = old * 2 + i128::from((bytes[bit / 8] >> (7 - bit % 8)) & 1);
                }
                value += if old > max { old - modulus } else { old };
            }
            if !(min..=max).contains(&value) {
                match overflow.as_str() {
                    "FAIL" => continue,
                    "SAT" => value = value.clamp(min, max),
                    _ => {}
                }
            }
            for bit in (start..start + width as usize).rev() {
                let mask = 1 << (7 - bit % 8);
                let byte = &mut bytes[bit / 8];
                *byte = if value & 1 == 1 {
                    *byte | mask
                } else {
                    *byte & !mask
                };
                value >>= 1;
            }
        }
        if let Some(entry) = vacant {
            entry.insert(StorageValue::String(Arc::new(new_value)));
        }
        Ok(())
    }
    /// Set a key-value pair in a specific database
    pub fn set(&mut self, db: u64, key: &[u8], value: &[u8]) {
        let db_map = self.map.entry(db).or_default();
        db_map.insert(
            Bytes::new(key),
            StorageValue::String(Arc::new(value.to_vec())),
        );
    }

    /// Set multiple key-value pairs atomically in a specific database
    pub fn mset(&mut self, db: u64, pairs: &[(&[u8], &[u8])]) {
        let db_map = self.map.entry(db).or_default();
        for (key, value) in pairs {
            db_map.insert(
                Bytes::new(key),
                StorageValue::String(Arc::new(value.to_vec())),
            );
        }
    }

    /// Get a value by key from a specific database
    pub fn get(&self, db: u64, key: &[u8]) -> Result<Option<Arc<Vec<u8>>>, &'static str> {
        match self.map.get(&db).and_then(|db_map| db_map.get(key)) {
            Some(StorageValue::String(value)) => Ok(Some(value.clone())),
            Some(StorageValue::Set(_))
            | Some(StorageValue::List(_))
            | Some(StorageValue::Hash(_))
            | Some(StorageValue::ZSet(_)) => {
                Err("WRONGTYPE Operation against a key holding the wrong kind of value")
            }
            None => Ok(None),
        }
    }

    /// Delete a key from a specific database
    pub fn del(&mut self, db: u64, key: &[u8]) {
        if let Some(db_map) = self.map.get_mut(&db) {
            db_map.remove(key);
        }
    }

    /// Null handler for PEXPIREAT - accepts but ignores expiration timestamp
    /// In future, this could store expiration metadata and trigger background cleanup
    #[allow(dead_code)]
    pub fn pexpireat(
        &mut self,
        _db: u64,
        _key: &[u8],
        _timestamp_ms: i64,
    ) -> Result<(), &'static str> {
        // For now, just accept and ignore the expiration
        // TODO: Implement actual expiration tracking and background cleanup
        Ok(())
    }

    /// Rename a key. Overwrites destination key if it exists.
    pub fn rename(&mut self, db: u64, old_key: &[u8], new_key: &[u8]) -> Result<(), &'static str> {
        let Some(db_map) = self.map.get_mut(&db) else {
            return Ok(());
        };

        // Remove old key and get its value
        let Some(value) = db_map.remove(old_key) else {
            return Ok(());
        };

        // Insert at new key (overwrites if exists)
        db_map.insert(Bytes::new(new_key), value);
        Ok(())
    }

    /// Rename a key only if the new key doesn't exist.
    pub fn renamenx(
        &mut self,
        db: u64,
        old_key: &[u8],
        new_key: &[u8],
    ) -> Result<(), &'static str> {
        let Some(db_map) = self.map.get_mut(&db) else {
            return Ok(());
        };

        // Check if destination already exists
        if db_map.contains_key(new_key) {
            return Ok(());
        }

        // Remove old key and get its value
        let Some(value) = db_map.remove(old_key) else {
            return Ok(());
        };

        // Insert at new key
        db_map.insert(Bytes::new(new_key), value);
        Ok(())
    }

    /// Move a key from one database to another. Overwrites destination key if it exists.
    pub fn move_key(
        &mut self,
        source_db: u64,
        dest_db: u64,
        key: &[u8],
    ) -> Result<(), &'static str> {
        // Get value from source db
        let value = {
            let Some(source_map) = self.map.get_mut(&source_db) else {
                return Ok(());
            };

            let Some(value) = source_map.remove(key) else {
                return Ok(());
            };

            value
        };

        // Insert into destination db
        let dest_map = self.map.entry(dest_db).or_default();
        dest_map.insert(Bytes::new(key), value);

        Ok(())
    }

    /// Copy a key to another key. If replace is false, won't overwrite existing destination.
    pub fn copy_key(
        &mut self,
        db: u64,
        dest_db: u64,
        source: &[u8],
        destination: &[u8],
        replace: bool,
    ) -> Result<(), &'static str> {
        if !replace
            && self
                .map
                .get(&dest_db)
                .is_some_and(|map| map.contains_key(destination))
        {
            return Ok(());
        }

        // Get source value and clone it
        let Some(value) = self.map.get(&db).and_then(|map| map.get(source)) else {
            return Ok(());
        };
        let cloned_value = value.clone();

        // Insert at destination
        self.map
            .entry(dest_db)
            .or_default()
            .insert(Bytes::new(destination), cloned_value);
        Ok(())
    }

    /// Append value to an existing string. Creates key if it doesn't exist.
    pub fn append(&mut self, db: u64, key: &[u8], value: &[u8]) -> Result<(), &'static str> {
        let db_map = self.map.entry(db).or_default();

        match db_map.entry(Bytes::new(key)) {
            BTreeEntry::Occupied(mut e) => match e.get_mut() {
                StorageValue::String(existing) => {
                    Arc::make_mut(existing).extend_from_slice(value);
                    Ok(())
                }
                _ => Err("WRONGTYPE Operation against a key holding the wrong kind of value"),
            },
            BTreeEntry::Vacant(e) => {
                // Key doesn't exist, create it
                e.insert(StorageValue::String(Arc::new(value.to_vec())));
                Ok(())
            }
        }
    }

    /// Overwrite part of a string at the specified offset.
    /// If the key doesn't exist, creates it with zero-byte padding.
    /// If the offset is beyond the current string length, pads with zero bytes.
    pub fn setrange(
        &mut self,
        db: u64,
        key: &[u8],
        offset: usize,
        value: &[u8],
    ) -> Result<(), &'static str> {
        let db_map = self.map.entry(db).or_default();

        match db_map.entry(Bytes::new(key)) {
            BTreeEntry::Occupied(mut e) => {
                match e.get_mut() {
                    StorageValue::String(existing) => {
                        let end_pos = offset
                            .checked_add(value.len())
                            .ok_or("offset out of range")?;
                        let bytes = Arc::make_mut(existing);

                        // Extend with zero bytes if needed
                        if end_pos > bytes.len() {
                            bytes.resize(end_pos, 0);
                        }

                        // Overwrite bytes at offset
                        bytes[offset..end_pos].copy_from_slice(value);
                        Ok(())
                    }
                    _ => Err("WRONGTYPE Operation against a key holding the wrong kind of value"),
                }
            }
            BTreeEntry::Vacant(e) => {
                // Key doesn't exist, create with zero-byte padding
                let end_pos = offset
                    .checked_add(value.len())
                    .ok_or("offset out of range")?;
                let mut bytes = vec![0u8; end_pos];
                bytes[offset..end_pos].copy_from_slice(value);
                e.insert(StorageValue::String(Arc::new(bytes)));
                Ok(())
            }
        }
    }

    pub fn setbit(
        &mut self,
        db: u64,
        key: &[u8],
        offset: u32,
        bit: u8,
    ) -> Result<(), &'static str> {
        let index = (offset / 8) as usize;
        let old = self
            .get(db, key)?
            .and_then(|bytes| bytes.as_slice().get(index).copied())
            .unwrap_or(0);
        let mask = 1 << (7 - offset % 8);
        let byte = match bit {
            0 => old & !mask,
            1 => old | mask,
            _ => return Err("bit must be 0 or 1"),
        };
        self.setrange(db, key, index, &[byte])
    }

    /// Increment the integer value of a key by 1. Creates key if it doesn't exist (starting from 0).
    pub fn incr(&mut self, db: u64, key: &[u8]) -> Result<(), &'static str> {
        let db_map = self.map.entry(db).or_default();

        match db_map.entry(Bytes::new(key)) {
            BTreeEntry::Occupied(mut e) => {
                match e.get_mut() {
                    StorageValue::String(existing) => {
                        // Parse current value as integer
                        let current_str = String::from_utf8_lossy(existing.as_slice());
                        let current: i64 = current_str
                            .parse()
                            .map_err(|_| "value is not an integer or out of range")?;

                        let new_value = current.checked_add(1).ok_or("increment would overflow")?;

                        *existing = Arc::new(new_value.to_string().into_bytes());
                        Ok(())
                    }
                    _ => Err("WRONGTYPE Operation against a key holding the wrong kind of value"),
                }
            }
            BTreeEntry::Vacant(e) => {
                // Key doesn't exist, start from 0 and increment to 1
                e.insert(StorageValue::String(Arc::new(b"1".to_vec())));
                Ok(())
            }
        }
    }

    /// Increment the integer value of a key by the given amount. Creates key if it doesn't exist (starting from 0).
    pub fn incrby(&mut self, db: u64, key: &[u8], increment: i64) -> Result<(), &'static str> {
        let db_map = self.map.entry(db).or_default();

        match db_map.entry(Bytes::new(key)) {
            BTreeEntry::Occupied(mut e) => {
                match e.get_mut() {
                    StorageValue::String(existing) => {
                        // Parse current value as integer
                        let current_str = String::from_utf8_lossy(existing.as_slice());
                        let current: i64 = current_str
                            .parse()
                            .map_err(|_| "value is not an integer or out of range")?;

                        let new_value = current
                            .checked_add(increment)
                            .ok_or("increment would overflow")?;

                        *existing = Arc::new(new_value.to_string().into_bytes());
                        Ok(())
                    }
                    _ => Err("WRONGTYPE Operation against a key holding the wrong kind of value"),
                }
            }
            BTreeEntry::Vacant(e) => {
                // Key doesn't exist, start from 0 and add increment
                e.insert(StorageValue::String(Arc::new(
                    increment.to_string().into_bytes(),
                )));
                Ok(())
            }
        }
    }

    /// Decrement the integer value of a key by 1. Creates key if it doesn't exist (starting from 0).
    pub fn decr(&mut self, db: u64, key: &[u8]) -> Result<(), &'static str> {
        let db_map = self.map.entry(db).or_default();

        match db_map.entry(Bytes::new(key)) {
            BTreeEntry::Occupied(mut e) => {
                match e.get_mut() {
                    StorageValue::String(existing) => {
                        // Parse current value as integer
                        let current_str = String::from_utf8_lossy(existing.as_slice());
                        let current: i64 = current_str
                            .parse()
                            .map_err(|_| "value is not an integer or out of range")?;

                        let new_value = current.checked_sub(1).ok_or("decrement would overflow")?;

                        *existing = Arc::new(new_value.to_string().into_bytes());
                        Ok(())
                    }
                    _ => Err("WRONGTYPE Operation against a key holding the wrong kind of value"),
                }
            }
            BTreeEntry::Vacant(e) => {
                // Key doesn't exist, start from 0 and decrement to -1
                e.insert(StorageValue::String(Arc::new(b"-1".to_vec())));
                Ok(())
            }
        }
    }

    /// Decrement the integer value of a key by the given amount. Creates key if it doesn't exist (starting from 0).
    pub fn decrby(&mut self, db: u64, key: &[u8], decrement: i64) -> Result<(), &'static str> {
        let db_map = self.map.entry(db).or_default();

        match db_map.entry(Bytes::new(key)) {
            BTreeEntry::Occupied(mut e) => {
                match e.get_mut() {
                    StorageValue::String(existing) => {
                        // Parse current value as integer
                        let current_str = String::from_utf8_lossy(existing.as_slice());
                        let current: i64 = current_str
                            .parse()
                            .map_err(|_| "value is not an integer or out of range")?;

                        let new_value = current
                            .checked_sub(decrement)
                            .ok_or("decrement would overflow")?;

                        *existing = Arc::new(new_value.to_string().into_bytes());
                        Ok(())
                    }
                    _ => Err("WRONGTYPE Operation against a key holding the wrong kind of value"),
                }
            }
            BTreeEntry::Vacant(e) => {
                // Key doesn't exist, start from 0 and subtract decrement
                let neg_decrement = decrement.checked_neg().ok_or("decrement would overflow")?;
                e.insert(StorageValue::String(Arc::new(
                    neg_decrement.to_string().into_bytes(),
                )));
                Ok(())
            }
        }
    }

    /// Clear all entries from all databases
    pub fn clear(&mut self) {
        self.map.clear();
    }

    /// Clear all entries from all databases (FLUSHALL)
    pub fn flushall(&mut self) -> Result<(), &'static str> {
        let databases = std::mem::take(&mut self.map);
        self.retire_databases(databases);
        Ok(())
    }

    /// Clear all entries from a specific database (FLUSHDB)
    pub fn flushdb(&mut self, db: u64) -> Result<(), &'static str> {
        if let Some(data) = self.map.remove(&db) {
            self.retire_databases([(db, data)].into());
        }
        Ok(())
    }

    /// Swap the contents of two databases (SWAPDB)
    pub fn swapdb(&mut self, db1: u64, db2: u64) -> Result<(), &'static str> {
        // Get db1 content (or empty map if doesn't exist)
        let content1 = self.map.remove(&db1);
        // Get db2 content (or empty map if doesn't exist)
        let content2 = self.map.remove(&db2);

        // Swap: insert db1 content into db2, and db2 content into db1
        if let Some(c1) = content1 {
            self.map.insert(db2, c1);
        }
        if let Some(c2) = content2 {
            self.map.insert(db1, c2);
        }

        Ok(())
    }
}
