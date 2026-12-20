use crate::{atoms, StorageInner};
use parking_lot::{RwLock, RwLockWriteGuard};
use rustler::{Atom, Term};
use smallvec::SmallVec;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

rustler::atoms! { move_op = "move" }

pub(crate) enum Scope {
    Empty,
    One(u64),
    Many(BTreeSet<u64>),
    All,
}

impl Scope {
    pub fn add(&mut self, db: u64) {
        match self {
            Self::Empty => *self = Self::One(db),
            Self::One(first) if *first != db => *self = Self::Many([*first, db].into()),
            Self::Many(ids) => {
                ids.insert(db);
            }
            _ => {}
        }
    }

    // Both command dispatchers use the same positions for database arguments.
    // Argument validation and command errors remain in the dispatchers.
    fn command(&mut self, db: u64, cmd: Term) {
        if matches!(self, Self::All) {
            return;
        }
        if let Ok((op, a, b)) = cmd.decode::<(Atom, Term, Term)>() {
            if op == atoms::swapdb() {
                // An explicit SWAPDB ignores the connection's selected DB.
                self.target(a);
                self.target(b);
                return;
            }
            if op == atoms::move_key() || op == move_op() {
                self.target(b);
            }
        } else if let Ok((op, arg)) = cmd.decode::<(Atom, Term)>() {
            if op == atoms::swapdb() {
                self.target(arg);
            }
        } else if let Ok((op, _, dest, _)) = cmd.decode::<(Atom, Term, Term, Term)>() {
            if op == atoms::move_key() || op == move_op() {
                self.target(dest);
            }
        } else if let Ok((op, _, _, _, dest)) = cmd.decode::<(Atom, Term, Term, Term, Term)>() {
            if op == atoms::copy() {
                self.target(dest);
            }
        } else if cmd
            .decode::<(Atom,)>()
            .is_ok_and(|(op,)| op == atoms::flushall())
        {
            *self = Self::All;
        }
        self.add(db);
    }

    fn target(&mut self, term: Term) {
        if let Ok(db) = term.decode::<u64>() {
            self.add(db);
        }
    }

    pub fn standalone(&mut self, db: u64, input: Term) {
        if input.is_tuple() {
            self.command(db, input);
        } else if let Ok(commands) = input.into_list_iterator() {
            for cmd in commands {
                self.command(db, cmd);
            }
        } else {
            // Lua chooses target databases at run time.
            *self = Self::All;
        }
    }

    pub fn replica<'a>(&mut self, commands: impl Iterator<Item = Term<'a>>) {
        for term in commands {
            if let Ok((db, cmd)) = term.decode::<(u64, Term)>() {
                self.command(db, cmd);
            }
        }
    }
}

// Keep Redis's default database range off the directory lock. Larger IDs
// use stable handles so directory changes never move a lock under a reader.
const INLINE: usize = 16;
type Slot = RwLock<StorageInner>;
type Directory = BTreeMap<u64, Arc<Slot>>;

pub(crate) struct Databases {
    slots: [Slot; INLINE],
    extra: RwLock<Directory>,
    empty: StorageInner,
    diverged: AtomicBool,
}

impl Databases {
    pub fn new(instructions: u64) -> Self {
        let empty = StorageInner::new(instructions);
        Self {
            slots: std::array::from_fn(|_| Slot::new(empty.empty_like())),
            extra: RwLock::default(),
            empty,
            diverged: AtomicBool::new(false),
        }
    }

    pub fn diverge(&self) {
        self.diverged.store(true, Ordering::Release);
    }

    pub fn diverged(&self) -> bool {
        self.diverged.load(Ordering::Acquire)
    }

    pub fn read<R>(&self, db: u64, wait: bool, f: impl FnOnce(&StorageInner) -> R) -> Option<R> {
        let extra;
        let slot = if db < INLINE as u64 {
            &self.slots[db as usize]
        } else {
            let directory = if wait {
                self.extra.read()
            } else {
                self.extra.try_read()?
            };
            extra = directory.get(&db).cloned();
            drop(directory);
            let Some(slot) = &extra else {
                return Some(f(&self.empty));
            };
            slot
        };
        let guard = if wait { slot.read() } else { slot.try_read()? };
        Some(f(&guard))
    }

    fn slot(&self, db: u64) -> Arc<Slot> {
        if let Some(slot) = self.extra.read().get(&db) {
            return slot.clone();
        }
        self.extra
            .write()
            .entry(db)
            .or_insert_with(|| Arc::new(Slot::new(self.empty.empty_like())))
            .clone()
    }

    pub fn write<R>(&self, scope: &Scope, f: impl FnOnce(&mut StorageInner) -> R) -> R {
        match scope {
            Scope::Empty => f(&mut self.empty.empty_like()),
            Scope::One(db) if *db < INLINE as u64 => f(&mut self.slots[*db as usize].write()),
            Scope::One(db) => f(&mut self.slot(*db).write()),
            Scope::Many(ids) => {
                // Resolve every handle before taking any database locks.
                let extra: SmallVec<[_; 2]> = ids
                    .range(INLINE as u64..)
                    .map(|&id| self.slot(id))
                    .collect();
                let mut extra = extra.iter();
                let guards = ids
                    .iter()
                    .map(|&id| {
                        let slot = if id < INLINE as u64 {
                            &self.slots[id as usize]
                        } else {
                            extra.next().unwrap().as_ref()
                        };
                        (id, slot.write())
                    })
                    .collect();
                let mut tx = Locked::new(self.empty.empty_like(), guards);
                f(&mut tx.inner)
            }
            Scope::All => {
                let mut directory = self.extra.write();
                let guards = self
                    .slots
                    .iter()
                    .enumerate()
                    .map(|(i, slot)| (i as u64, slot.write()))
                    .chain(directory.iter().map(|(&id, slot)| (id, slot.write())))
                    .collect();
                let mut tx = Locked::new(self.empty.empty_like(), guards);
                let result = f(&mut tx.inner);
                tx.restore();
                let created = std::mem::take(&mut tx.inner.map);
                drop(tx);
                for (id, db) in created {
                    let mut inner = self.empty.empty_like();
                    inner.map.insert(id, db);
                    directory.insert(id, Arc::new(Slot::new(inner)));
                }
                directory
                    .retain(|_, slot| Arc::strong_count(slot) > 1 || !slot.read().map.is_empty());
                result
            }
        }
    }
}

type Guards<'a> = SmallVec<[(u64, RwLockWriteGuard<'a, StorageInner>); 2]>;

// Move database indexes into the existing command dispatcher without copying
// keys or values. Restore all indexes before releasing any participating lock.
struct Locked<'a> {
    inner: StorageInner,
    guards: Guards<'a>,
}

impl<'a> Locked<'a> {
    fn new(mut inner: StorageInner, mut guards: Guards<'a>) -> Self {
        for (id, slot) in &mut guards {
            if let Some(db) = slot.map.remove(id) {
                inner.map.insert(*id, db);
            }
        }
        Self { inner, guards }
    }

    fn restore(&mut self) {
        for (id, slot) in &mut self.guards {
            if let Some(db) = self.inner.map.remove(id) {
                slot.map.insert(*id, db);
            }
        }
        self.guards.clear();
    }
}

impl Drop for Locked<'_> {
    fn drop(&mut self) {
        self.restore();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn global_writes_cover_existing_and_new_database_ids() {
        let data = Databases::new(1_000_000);
        data.write(&Scope::One(100), |s| s.set(100, b"k", b"before"));
        data.write(&Scope::All, |s| {
            s.flushall().unwrap();
            s.set(200, b"k", b"after");
            for id in [0, 100, 200] {
                assert!(data.read(id, false, |_| ()).is_none());
            }
        });
        assert_eq!(
            data.read(100, false, |s| s.read_db(100).get(b"k").unwrap().is_none()),
            Some(true)
        );
        data.read(200, false, |s| {
            assert_eq!(
                s.read_db(200).get(b"k").unwrap().unwrap().as_slice(),
                b"after"
            );
        })
        .unwrap();
    }

    #[test]
    fn staging_writes_leave_live_reads_available_until_publication() {
        let data = Databases::new(1_000_000);
        for (live, staging) in [(0, 1), (17, u64::MAX)] {
            data.write(&Scope::One(live), |s| s.set(live, b"key", b"old"));
            data.write(&Scope::One(staging), |s| {
                s.set(staging, b"key", b"new");
                assert!(data.read(staging, false, |_| ()).is_none());
                assert_eq!(
                    data.read(live, false, |s| {
                        s.read_db(live).get(b"key").unwrap().unwrap().as_slice() == b"old"
                    }),
                    Some(true)
                );
            });
            data.write(&Scope::Many([staging, live].into()), |s| {
                s.move_key(staging, live, b"key").unwrap();
                assert!(data.read(staging, false, |_| ()).is_none());
                assert!(data.read(live, false, |_| ()).is_none());
                assert!(data.read(2, false, |_| ()).is_some());
            });
            data.read(live, false, |s| {
                assert_eq!(
                    s.read_db(live).get(b"key").unwrap().unwrap().as_slice(),
                    b"new"
                );
            })
            .unwrap();
        }
    }
}
