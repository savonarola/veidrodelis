use crossbeam_utils::{
    sync::{ShardedLock, ShardedLockReadGuard, ShardedLockWriteGuard},
    CachePadded,
};
use parking_lot::{RwLock, RwLockWriteGuard};
use std::ops::{Deref, DerefMut};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    TryLockError,
};

pub(crate) struct ShardedRwLock<T> {
    data: ShardedLock<T>,
    gate: RwLock<()>,
    // This flag discourages new readers while a writer acquires all shards.
    // ShardedLock provides exclusion even if a reader misses the flag.
    pending: CachePadded<AtomicBool>,
}

struct Pending<'a>(&'a AtomicBool);

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

// Drop the shard locks before clearing pending and opening the gate.
pub(crate) struct WriteGuard<'a, T> {
    data: ShardedLockWriteGuard<'a, T>,
    _pending: Option<Pending<'a>>,
    _gate: RwLockWriteGuard<'a, ()>,
}

impl<T> Deref for WriteGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.data
    }
}

impl<T> DerefMut for WriteGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.data
    }
}

fn try_guard<T>(result: std::sync::TryLockResult<T>) -> Option<T> {
    match result {
        Ok(guard) => Some(guard),
        Err(TryLockError::Poisoned(err)) => Some(err.into_inner()),
        Err(TryLockError::WouldBlock) => None,
    }
}

impl<T> ShardedRwLock<T> {
    pub(crate) fn new(value: T) -> Self {
        Self {
            data: ShardedLock::new(value),
            gate: RwLock::new(()),
            pending: CachePadded::new(AtomicBool::new(false)),
        }
    }

    pub(crate) fn try_read(&self) -> Option<ShardedLockReadGuard<'_, T>> {
        if self.pending.load(Ordering::Relaxed) {
            return None;
        }
        try_guard(self.data.try_read())
    }

    pub(crate) fn read(&self) -> ShardedLockReadGuard<'_, T> {
        if let Some(guard) = self.try_read() {
            return guard;
        }
        let _gate = self.gate.read();
        self.data.read().unwrap_or_else(|err| err.into_inner())
    }

    pub(crate) fn write(&self) -> WriteGuard<'_, T> {
        let gate = self.gate.write();
        self.pending.store(true, Ordering::Relaxed);
        let pending = Pending(&self.pending);
        WriteGuard {
            data: self.data.write().unwrap_or_else(|err| err.into_inner()),
            _pending: Some(pending),
            _gate: gate,
        }
    }

    pub(crate) fn try_write(&self) -> Option<WriteGuard<'_, T>> {
        let gate = self.gate.try_write()?;
        Some(WriteGuard {
            data: try_guard(self.data.try_write())?,
            _pending: None,
            _gate: gate,
        })
    }
}
