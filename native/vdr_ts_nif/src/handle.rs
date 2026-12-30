use crate::{atoms, TStorage};
use arc_swap::ArcSwapOption;
use rustler::{Atom, Decoder, Encoder, Env, LocalPid, Monitor, NifResult, ResourceArc, Term};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

// Each publication gets its own monitor target. A delayed down callback can
// only invalidate its own generation, even when the same ID is reused.
struct Owner(AtomicBool);

#[rustler::resource_impl(register = false)]
impl rustler::Resource for Owner {
    fn down(&self, _env: Env, _pid: LocalPid, _monitor: Monitor) {
        self.0.store(false, Ordering::Release);
    }
}

struct Publication {
    owner: ResourceArc<Owner>,
    storage: Target,
}

enum Target {
    Memory(ResourceArc<TStorage>),
    #[cfg(feature = "rocksdb")]
    Rocks(Atom, LocalPid, ResourceArc<crate::rocks::Store>),
    Unavailable(Atom),
}

type Slot = Arc<ArcSwapOption<Publication>>;

struct Publisher(Slot);
struct Reader(Slot);

impl Drop for Publisher {
    fn drop(&mut self) {
        self.0.store(None);
    }
}

#[rustler::resource_impl(register = false)]
impl rustler::Resource for Publisher {}
#[rustler::resource_impl(register = false)]
impl rustler::Resource for Reader {}

pub fn register(env: Env) -> bool {
    env.register::<Owner>().is_ok()
        && env.register::<Publisher>().is_ok()
        && env.register::<Reader>().is_ok()
}

#[rustler::nif]
fn new_publisher(env: Env) -> Term {
    ResourceArc::new(Publisher(Arc::new(ArcSwapOption::empty()))).encode(env)
}

#[rustler::nif]
fn read_handle(env: Env, publisher: ResourceArc<Publisher>) -> Term {
    ResourceArc::new(Reader(publisher.0.clone())).encode(env)
}

#[rustler::nif]
fn publish(
    env: Env,
    publisher: ResourceArc<Publisher>,
    pid: LocalPid,
    state: Term,
) -> NifResult<Atom> {
    let storage = if let Ok(reason) = state.decode::<Atom>() {
        Target::Unavailable(reason)
    } else if let Ok(storage) = state.decode::<ResourceArc<TStorage>>() {
        Target::Memory(storage)
    } else {
        #[cfg(feature = "rocksdb")]
        {
            let (tag, pid, db) = state.decode()?;
            Target::Rocks(tag, pid, db)
        }
        #[cfg(not(feature = "rocksdb"))]
        return Err(rustler::Error::BadArg);
    };
    let owner = ResourceArc::new(Owner(AtomicBool::new(true)));
    if owner.monitor(Some(env), &pid).is_some() && owner.monitor(Some(env), &env.pid()).is_some() {
        publisher
            .0
            .store(Some(Arc::new(Publication { owner, storage })));
    } else {
        publisher.0.store(None);
    }
    Ok(atoms::ok())
}

#[rustler::nif]
fn disconnect(publisher: ResourceArc<Publisher>) -> bool {
    publisher.0.store(None);
    Arc::strong_count(&publisher.0) > 1
}

#[rustler::nif]
fn current_publication(reader: &Reader, owner: &Owner) -> bool {
    reader
        .0
        .load()
        .as_ref()
        .is_some_and(|p| std::ptr::eq(&*p.owner, owner) && owner.0.load(Ordering::Acquire))
}

pub struct Source<'a>(SourceKind<'a>);

enum SourceKind<'a> {
    Handle(&'a Reader),
    Direct(&'a TStorage),
}

impl<'a> Decoder<'a> for Source<'a> {
    fn decode(term: Term<'a>) -> NifResult<Self> {
        Ok(Self(match term.decode::<&Reader>() {
            Ok(reader) => SourceKind::Handle(reader),
            Err(_) => SourceKind::Direct(term.decode()?),
        }))
    }
}

impl Source<'_> {
    pub fn read<'a>(
        &self,
        env: Env<'a>,
        wait: bool,
        read: impl FnOnce(&crate::StorageInner) -> Term<'a>,
    ) -> Term<'a> {
        self.with_storage(env, |storage| {
            // Only a dirty scheduler may wait behind a replication batch.
            let inner = if wait {
                storage.data.read()
            } else if let Some(guard) = storage.data.try_read() {
                guard
            } else {
                return atoms::busy().encode(env);
            };
            if inner.diverged {
                return (atoms::error(), atoms::diverged()).encode(env);
            }
            read(&inner)
        })
    }

    pub fn with_storage<'a>(
        &self,
        env: Env<'a>,
        read: impl FnOnce(&TStorage) -> Term<'a>,
    ) -> Term<'a> {
        match &self.0 {
            SourceKind::Direct(storage) if storage.staging.closed() => {
                (atoms::error(), atoms::closed()).encode(env)
            }
            SourceKind::Direct(storage) => read(storage),
            SourceKind::Handle(reader) => {
                let current = reader.0.load();
                match current.as_ref() {
                    Some(p) if p.owner.0.load(Ordering::Acquire) => match &p.storage {
                        Target::Memory(storage) => read(storage),
                        Target::Unavailable(reason) => (atoms::error(), *reason).encode(env),
                        #[cfg(feature = "rocksdb")]
                        Target::Rocks(tag, pid, db) => {
                            (atoms::external(), (*tag, *pid, db), &p.owner).encode(env)
                        }
                    },
                    _ => (atoms::error(), atoms::not_connected()).encode(env),
                }
            }
        }
    }
}
