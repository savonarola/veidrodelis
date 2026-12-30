use parking_lot::{Mutex, RwLock};
use rocksdb::{
    BlockBasedOptions, Cache, OptimisticTransactionDB, Options, Transaction, WriteOptions,
};
use rustler::{Atom, Binary, Encoder, Env, Error, NewBinary, NifResult, ResourceArc, Term};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
type DB = OptimisticTransactionDB;
mod collections;
mod lua;
mod transaction;
mod writes;

rustler::atoms! { ok, closed, close_store, wrongtype, sample_limit, not_found, same_database, invalid_data, pending }

const SAMPLE_LIMIT: &str = "random sample exceeds one million entries";

const MARKER: &[u8] = &[0];
const RESET: &[u8] = &[0, 1];
const NEXT_DB: &[u8] = &[0, 2];
const DATABASES: &[u8] = &[0, 3];
const HASH: &[u8] = &[1];

pub(crate) struct Store {
    db: Arc<RwLock<Option<DB>>>,
    lua: Arc<std::sync::Mutex<Option<lua::Runtime>>>,
    reclaim: mpsc::SyncSender<()>,
    closing: Arc<AtomicBool>,
    writer: Option<rustler::LocalPid>,
}

#[rustler::resource_impl]
impl rustler::Resource for Store {
    fn down(&self, _: Env, _: rustler::LocalPid, _: rustler::Monitor) {
        // Close on the background thread. A scheduler must not wait for readers or disk I/O.
        self.closing.store(true, Ordering::Release);
        let _ = self.reclaim.try_send(());
    }

    fn destructor(self, env: Env) {
        if let Some(pid) = self.writer {
            let _ = env.send(&pid, close_store());
        }
    }
}

// Only the client resource controls the writer's lifetime. The writer keeps
// its own resource so it can commit pending writes before closing the database.
#[rustler::nif(name = "rocks_handle")]
fn handle<'a>(env: Env<'a>, store: &Store) -> Term<'a> {
    let handle = ResourceArc::new(Store {
        db: store.db.clone(),
        lua: store.lua.clone(),
        reclaim: store.reclaim.clone(),
        closing: store.closing.clone(),
        writer: Some(env.pid()),
    });
    handle.monitor(Some(env), &env.pid());
    handle.encode(env)
}

struct Ticket(Mutex<Option<(rustler::OwnedEnv, rustler::env::SavedTerm)>>);

#[rustler::resource_impl]
impl rustler::Resource for Ticket {}

#[rustler::nif(name = "rocks_ticket")]
fn ticket(env: Env) -> Term {
    ResourceArc::new(Ticket(Mutex::new(None))).encode(env)
}

#[rustler::nif(name = "rocks_complete", schedule = "DirtyCpu")]
fn complete(ticket: &Ticket, result: Term) -> Atom {
    let heap = rustler::OwnedEnv::new();
    let value = heap.save(result);
    *ticket.0.lock() = Some((heap, value));
    ok()
}

#[rustler::nif(name = "rocks_result", schedule = "DirtyCpu")]
fn result<'a>(env: Env<'a>, ticket: &Ticket) -> Term<'a> {
    match ticket.0.lock().as_ref() {
        Some((heap, value)) => heap.run(|src| value.load(src).in_env(env)),
        None => pending().encode(env),
    }
}

fn failure(reason: Atom) -> Error {
    Error::Term(Box::new(reason))
}

fn io_error(error: rocksdb::Error) -> Error {
    Error::Term(Box::new(error.to_string()))
}

fn binary<'a>(env: Env<'a>, bytes: &[u8]) -> Binary<'a> {
    let mut result = NewBinary::new(env, bytes.len());
    result.as_mut_slice().copy_from_slice(bytes);
    result.into()
}

fn root(number: u32, key: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(5 + key.len());
    bytes.push(1);
    bytes.extend(number.to_be_bytes());
    bytes.extend(key);
    bytes
}

fn mapping(n: u64) -> Vec<u8> {
    match u32::try_from(n) {
        Ok(short) => [DATABASES, &short.to_be_bytes()].concat(),
        Err(_) => [DATABASES, &n.to_be_bytes()].concat(),
    }
}

fn decode_id(value: &[u8]) -> NifResult<u32> {
    Ok(u32::from_be_bytes(
        value.try_into().map_err(|_| failure(invalid_data()))?,
    ))
}

// Resolve the database and read its keys from the same snapshot. The final
// number is reserved for reads of databases that have never been written.
fn physical(
    view: &rocksdb::SnapshotWithThreadMode<impl rocksdb::DBAccess>,
    n: u64,
) -> NifResult<u32> {
    view.get_pinned(mapping(n))
        .map_err(io_error)?
        .as_deref()
        .map(decode_id)
        .unwrap_or(Ok(u32::MAX))
}

// Generation zero is reserved for absent keys and strings.
fn metadata(value: Option<&[u8]>) -> NifResult<(Kind, u64)> {
    match value {
        None => Ok((Kind::Missing, 0)),
        Some([0, ..]) => Ok((Kind::String, 0)),
        Some([5, rest @ ..]) => {
            let (id, body) = rest
                .split_at_checked(8)
                .ok_or_else(|| failure(invalid_data()))?;
            let id = u64::from_be_bytes(id.try_into().unwrap());
            let kind = Kind::decode(Some(body))?;
            if id == 0 || kind == Kind::String {
                return Err(failure(invalid_data()));
            }
            Ok((kind, id))
        }
        _ => Err(failure(invalid_data())),
    }
}

fn prefix(id: u64) -> Vec<u8> {
    [&[3][..], &id.to_be_bytes(), &[0]].concat()
}

fn reclaim_one(db: &DB) -> Result<bool, rocksdb::Error> {
    let mut it = db.raw_iterator();
    it.seek([4]);
    it.status()?;
    let Some([4, lower @ ..]) = it.key() else {
        return Ok(false);
    };
    if matches!(lower, [1, _, _, _, _]) {
        let tx = db.transaction();
        let mut roots = db.raw_iterator();
        roots.seek(lower);
        for _ in 0..256 {
            let Some(key) = roots.key().filter(|k| k.starts_with(lower)) else {
                tx.delete(it.key().unwrap())?;
                break;
            };
            if let Ok((_, id)) = metadata(roots.value()) {
                if id != 0 {
                    tx.put([&[4][..], &prefix(id)].concat(), [])?;
                }
            }
            tx.delete(key)?;
            roots.next();
        }
        roots.status()?;
        tx.commit()?;
        return Ok(true);
    }
    let mut upper = lower.to_vec();
    if !matches!(lower, [3, .., 0]) {
        return Ok(false);
    }
    upper[lower.len() - 1] = 1;
    db.delete_range_cf(db.cf_handle("default").unwrap(), lower, &upper)?;
    db.delete(it.key().unwrap())?;
    Ok(true)
}

#[rustler::nif(name = "rocks_open", schedule = "DirtyIo")]
fn open(
    env: Env,
    path: String,
    direct: bool,
    cache_mb: usize,
    jobs: i32,
    buffer_mb: usize,
) -> NifResult<Term> {
    let mut opts = Options::default();
    opts.create_if_missing(true);
    let mut table = BlockBasedOptions::default();
    table.set_block_cache(&Cache::new_lru_cache(cache_mb << 20));
    table.set_cache_index_and_filter_blocks(true);
    opts.set_block_based_table_factory(&table);
    opts.set_max_background_jobs(jobs);
    opts.set_write_buffer_size(buffer_mb << 20);
    opts.set_use_direct_reads(direct);
    opts.set_use_direct_io_for_flush_and_compaction(direct);
    let db = Arc::new(RwLock::new(Some(open_db(&opts, path)?)));
    let (reclaim, rx) = mpsc::sync_channel(1);
    let closing = Arc::new(AtomicBool::new(false));
    let shutdown = closing.clone();
    let shared = db.clone();
    std::thread::Builder::new()
        .name("rocks-reclaim".into())
        .spawn(move || {
            while rx.recv().is_ok() {
                loop {
                    if shutdown.load(Ordering::Acquire) {
                        shared.write().take();
                        return;
                    }
                    let guard = shared.read();
                    let Some(db) = guard.as_ref() else { return };
                    if !matches!(reclaim_one(db), Ok(true)) {
                        break;
                    }
                }
            }
        })
        .map_err(|e| Error::Term(Box::new(e.to_string())))?;
    let _ = reclaim.try_send(());
    let store = ResourceArc::new(Store {
        db,
        reclaim,
        closing,
        lua: Arc::default(),
        writer: None,
    });
    Ok((ok(), store).encode(env))
}

#[rustler::nif(name = "rocks_flush", schedule = "DirtyIo")]
fn flush(store: ResourceArc<Store>) -> NifResult<Atom> {
    let guard = store.db.read();
    guard
        .as_ref()
        .ok_or_else(|| failure(closed()))?
        .flush()
        .map_err(io_error)?;
    Ok(ok())
}

#[rustler::nif(name = "rocks_sync_wal", schedule = "DirtyIo")]
fn sync_wal(store: ResourceArc<Store>) -> NifResult<Atom> {
    let guard = store.db.read();
    guard
        .as_ref()
        .ok_or_else(|| failure(closed()))?
        .flush_wal(true)
        .map_err(io_error)?;
    Ok(ok())
}

#[rustler::nif(name = "rocks_close", schedule = "DirtyIo")]
fn close(store: ResourceArc<Store>) -> Atom {
    store.db.write().take();
    ok()
}

#[rustler::nif(name = "rocks_checkpoint", schedule = "DirtyIo")]
fn checkpoint<'a>(env: Env<'a>, store: ResourceArc<Store>) -> NifResult<Term<'a>> {
    let guard = store.db.read();
    let db = guard.as_ref().ok_or_else(|| failure(closed()))?;
    let marker = db.get_pinned(MARKER).map_err(io_error)?;
    Ok(match marker {
        Some(value) => (ok(), binary(env, &value)).encode(env),
        None => not_found().encode(env),
    })
}

#[rustler::nif(name = "rocks_get", schedule = "DirtyIo")]
fn get<'a>(
    env: Env<'a>,
    store: ResourceArc<Store>,
    number: u64,
    key: Binary,
) -> NifResult<(Atom, Option<Binary<'a>>)> {
    let guard = store.db.read();
    let db = guard.as_ref().ok_or_else(|| failure(closed()))?;
    let view = db.snapshot();
    let value = view
        .get_pinned(root(physical(&view, number)?, &key))
        .map_err(io_error)?;
    match value.as_deref() {
        None => Ok((ok(), None)),
        Some([0, data @ ..]) => Ok((ok(), Some(binary(env, data)))),
        Some([1..=5, ..]) => Err(failure(wrongtype())),
        _ => Err(failure(invalid_data())),
    }
}

#[rustler::nif(name = "rocks_hmget", schedule = "DirtyIo")]
fn hmget<'a>(
    env: Env<'a>,
    store: ResourceArc<Store>,
    number: u64,
    key: Binary,
    fields: Vec<Binary>,
) -> NifResult<(Atom, Vec<Option<Binary<'a>>>)> {
    let guard = store.db.read();
    let db = guard.as_ref().ok_or_else(|| failure(closed()))?;
    let view = db.snapshot();
    let number = physical(&view, number)?;
    Ok((ok(), hash_fields(env, db, &view, number, key, fields)?))
}

fn hash_fields<'a>(
    env: Env<'a>,
    db: &DB,
    view: &rocksdb::SnapshotWithThreadMode<DB>,
    number: u32,
    key: Binary,
    fields: Vec<Binary>,
) -> NifResult<Vec<Option<Binary<'a>>>> {
    let cf = db
        .cf_handle("default")
        .ok_or_else(|| failure(invalid_data()))?;
    let value = view.get_pinned(root(number, &key)).map_err(io_error)?;
    let prefix = match metadata(value.as_deref())? {
        (Kind::Missing, _) => return Ok(vec![None; fields.len()]),
        (Kind::Hash, id) => prefix(id),
        _ => return Err(failure(wrongtype())),
    };
    let mut keys = Vec::with_capacity(fields.len());
    for field in &fields {
        keys.push([prefix.as_slice(), field.as_slice()].concat());
    }
    let mut options = rocksdb::ReadOptions::default();
    options.set_snapshot(view);
    let results = db.batched_multi_get_cf_opt(cf, &keys, false, &options);
    let mut values = Vec::with_capacity(fields.len());
    for result in results {
        values.push(result.map_err(io_error)?.map(|v| binary(env, &v)));
    }
    Ok(values)
}

type Edge<'a> = Option<(Binary<'a>, bool)>;

fn scan_rows(
    view: &rocksdb::SnapshotWithThreadMode<impl rocksdb::DBAccess>,
    prefix: Vec<u8>,
    bounds: (bool, Edge, Edge),
    count: usize,
    mut push: impl FnMut(&[u8], &[u8]) -> NifResult<()>,
) -> NifResult<()> {
    let (reverse, lo, hi) = bounds;
    let mut start = prefix.clone();
    let mut end = prefix.clone();
    if let Some((key, inclusive)) = lo {
        start.extend_from_slice(&key);
        if !inclusive {
            start.push(0);
        }
    }
    if let Some((key, inclusive)) = hi {
        end.extend_from_slice(&key);
        if inclusive {
            end.push(0);
        }
    } else {
        while end.last() == Some(&255) {
            end.pop();
        }
        *end.last_mut().ok_or(Error::BadArg)? += 1;
    }
    let mut it = view.raw_iterator();
    if reverse {
        it.seek_for_prev(&end);
        if it.key() == Some(end.as_slice()) {
            it.prev();
        }
    } else {
        it.seek(&start);
    }
    for _ in 0..count {
        let Some(k) = it.key() else { break };
        if k < start.as_slice() || k >= end.as_slice() {
            break;
        }
        push(
            &k[prefix.len()..],
            it.value().ok_or_else(|| failure(invalid_data()))?,
        )?;
        if reverse {
            it.prev();
        } else {
            it.next();
        }
    }
    it.status().map_err(io_error)?;
    Ok(())
}

#[rustler::nif(name = "rocks_scan", schedule = "DirtyIo")]
fn scan<'a>(
    env: Env<'a>,
    store: ResourceArc<Store>,
    number: u64,
    hash: Option<Binary>,
    cursor: Option<Binary>,
    count: usize,
    prefix: Binary,
) -> NifResult<(Atom, Vec<Term<'a>>)> {
    let guard = store.db.read();
    let db = guard.as_ref().ok_or_else(|| failure(closed()))?;
    let view = db.snapshot();
    let number = physical(&view, number)?;
    let mut bound = if let Some(key) = &hash {
        match metadata(
            view.get_pinned(root(number, key))
                .map_err(io_error)?
                .as_deref(),
        )? {
            (Kind::Missing, _) => return Ok((ok(), Vec::new())),
            (Kind::Hash, id) => self::prefix(id),
            _ => return Err(failure(wrongtype())),
        }
    } else {
        root(number, &[])
    };
    let offset = bound.len();
    bound.extend(prefix.as_slice());
    let mut iter = view.raw_iterator();
    if let Some(after) = cursor.filter(|c| c.as_slice() >= prefix.as_slice()) {
        let mut start = bound[..offset].to_vec();
        start.extend(after.as_slice());
        start.push(0);
        iter.seek(start);
    } else {
        iter.seek(&bound);
    }

    let mut rows = Vec::with_capacity(count.min(1024));
    while rows.len() < count {
        let Some(key) = iter.key() else { break };
        if !key.starts_with(&bound) {
            break;
        }
        let name = binary(env, &key[offset..]);
        rows.push(if hash.is_some() {
            let value = iter.value().ok_or_else(|| failure(invalid_data()))?;
            (name, binary(env, value)).encode(env)
        } else {
            name.encode(env)
        });
        if rows.len() == count {
            break;
        }
        iter.next();
    }
    iter.status().map_err(io_error)?;
    Ok((ok(), rows))
}

#[derive(rustler::NifTaggedEnum)]
enum Command<'a> {
    ClearDb(u64),
    ClearAll(u32),
    Exchange(u64, u64),
    Copy(Binary<'a>, Binary<'a>, bool, u64),
    Rename(Binary<'a>, Binary<'a>),
    Renamenx(Binary<'a>, Binary<'a>),
    Move(Binary<'a>, u64, bool),
    MoveKey(Binary<'a>, u64),
    Set(Binary<'a>, Binary<'a>),
    Hset(Binary<'a>, Binary<'a>, Binary<'a>),
    Hmset(Binary<'a>, Vec<(Binary<'a>, Binary<'a>)>),
    Hdel(Binary<'a>, Vec<Binary<'a>>),
    Hgetdel(Binary<'a>, Vec<Binary<'a>>),
    Hsetnx(Binary<'a>, Binary<'a>, Binary<'a>),
    Del(Vec<Binary<'a>>),
    Sadd(Binary<'a>, Vec<Binary<'a>>),
    Srem(Binary<'a>, Vec<Binary<'a>>),
    Zadd(Binary<'a>, Vec<(f64, Binary<'a>)>, Vec<Term<'a>>),
    Zrem(Binary<'a>, Vec<Binary<'a>>),
    Zincrby(Binary<'a>, f64, Binary<'a>),
    Zpopmin(Binary<'a>, usize),
    Zpopmax(Binary<'a>, usize),
    Zremrangebyrank(Binary<'a>, i64, i64),
    Zremrangebyscore(Binary<'a>, Term<'a>, Term<'a>),
    Zremrangebylex(Binary<'a>, Term<'a>, Term<'a>),
    Sunionstore(Binary<'a>, Vec<Binary<'a>>),
    Sinterstore(Binary<'a>, Vec<Binary<'a>>),
    Sdiffstore(Binary<'a>, Vec<Binary<'a>>),
    Zunionstore(Binary<'a>, Vec<Binary<'a>>, Vec<f64>, Atom),
    Zinterstore(Binary<'a>, Vec<Binary<'a>>, Vec<f64>, Atom),
    Zdiffstore(Binary<'a>, Vec<Binary<'a>>),
    Zrangestore(Binary<'a>, Binary<'a>, String, String, Vec<String>),
    Smove(Binary<'a>, Binary<'a>, Binary<'a>),
    Lpush(Binary<'a>, Vec<Binary<'a>>),
    Rpush(Binary<'a>, Vec<Binary<'a>>),
    Lpop(Binary<'a>),
    Rpop(Binary<'a>),
    LpopCount(Binary<'a>, usize),
    RpopCount(Binary<'a>, usize),
    Lpushx(Binary<'a>, Vec<Binary<'a>>),
    Rpushx(Binary<'a>, Vec<Binary<'a>>),
    Lset(Binary<'a>, i64, Binary<'a>),
    Ltrim(Binary<'a>, i64, i64),
    Lrem(Binary<'a>, i64, Binary<'a>),
    Linsert(Binary<'a>, Atom, Binary<'a>, Binary<'a>),
    Lmove(Binary<'a>, Binary<'a>, Atom, Atom),
    Rpoplpush(Binary<'a>, Binary<'a>),
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Missing,
    String,
    Hash,
    Set(u64),
    Sorted(u64),
    List(u64, u64),
}

struct Batch<'a> {
    writes: Transaction<'a, DB>,
    last_hash: Option<(u32, Vec<u8>, Vec<u8>)>,
    generation: u64,
    retired: bool,
}

impl Batch<'_> {
    fn resolve(&self, n: u64) -> NifResult<u32> {
        let key = mapping(n);
        if let Some(id) = self.writes.get_pinned(&key).map_err(io_error)? {
            return decode_id(&id);
        }
        let id = self
            .writes
            .get_pinned(NEXT_DB)
            .map_err(io_error)?
            .as_deref()
            .map(decode_id)
            .transpose()?
            .unwrap_or(0);
        self.writes
            .put(
                NEXT_DB,
                id.checked_add(1).ok_or(Error::BadArg)?.to_be_bytes(),
            )
            .map_err(io_error)?;
        self.writes.put(key, id.to_be_bytes()).map_err(io_error)?;
        Ok(id)
    }

    fn clear_db(&mut self, n: u64) -> NifResult<()> {
        let key = mapping(n);
        if let Some(value) = self.writes.get(&key).map_err(io_error)? {
            self.writes
                .put([&[4][..], &root(decode_id(&value)?, &[])].concat(), [])
                .map_err(io_error)?;
            self.writes.delete(key).map_err(io_error)?;
            self.retired = true;
        }
        Ok(())
    }
    fn kind(&self, key: &[u8]) -> NifResult<(Kind, u64)> {
        metadata(self.writes.get_pinned(key).map_err(io_error)?.as_deref())
    }

    fn collection_id(&mut self, name: &[u8]) -> NifResult<(Kind, u64)> {
        match self.kind(name)? {
            (Kind::Missing, _) => {
                // Every allocation stages at least one root mutation. RocksDB
                // advances its sequence by the number of committed mutations.
                self.generation = self.generation.checked_add(1).ok_or(Error::BadArg)?;
                Ok((Kind::Missing, self.generation))
            }
            existing => Ok(existing),
        }
    }

    fn put_root(&self, name: &[u8], id: u64, body: &[u8]) -> NifResult<()> {
        if id == 0 {
            return Err(failure(invalid_data()));
        }
        self.writes
            .put(name, [&[5][..], &id.to_be_bytes(), body].concat())
            .map_err(io_error)
    }

    fn replace(&mut self, number: u32, key: &[u8], value: Option<&[u8]>) -> NifResult<()> {
        let name = root(number, key);
        let (kind, id) = self.kind(&name)?;
        if !matches!(kind, Kind::Missing | Kind::String) {
            self.writes
                .put([&[4][..], &prefix(id)].concat(), [])
                .map_err(io_error)?;
            self.retired = true;
        }
        if let Some(bytes) = value {
            self.writes
                .put(&name, [&[0][..], bytes].concat())
                .map_err(io_error)?;
        } else {
            self.writes.delete(&name).map_err(io_error)?;
        }
        Ok(())
    }

    fn stage<'a>(
        &mut self,
        env: Env<'a>,
        number: u32,
        command: Command<'a>,
        replies: bool,
    ) -> NifResult<Term<'a>> {
        if !matches!(command, Command::Hset(..)) {
            self.last_hash = None;
        }
        match command {
            Command::Copy(..)
            | Command::Rename(..)
            | Command::Renamenx(..)
            | Command::Move(..)
            | Command::MoveKey(..) => {
                let copy = matches!(command, Command::Copy(..));
                let rename = matches!(command, Command::Rename(..) | Command::Renamenx(..));
                let (src, dst, target, replace) = match command {
                    Command::Copy(s, d, r, t) => (s, d, self.resolve(t)?, r),
                    Command::Rename(s, d) => (s, d, number, true),
                    Command::Renamenx(s, d) => (s, d, number, false),
                    Command::Move(k, t, r) => (k, k, self.resolve(t)?, r),
                    // The replication stream contains only successful moves.
                    Command::MoveKey(k, t) => (k, k, self.resolve(t)?, true),
                    _ => unreachable!(),
                };
                let source = root(number, &src);
                let name = root(target, &dst);
                if source == name && !rename {
                    if copy {
                        return Err(Error::BadArg);
                    }
                    if matches!(command, Command::Move(..)) {
                        return Err(failure(same_database()));
                    }
                    return Ok(true.encode(env));
                }
                let Some(raw) = self.writes.get(&source).map_err(io_error)? else {
                    if rename && replies {
                        return Err(failure(not_found()));
                    }
                    return Ok(false.encode(env));
                };
                if source == name {
                    return Ok(replace.encode(env));
                }
                if !replace && self.kind(&name)?.0 != Kind::Missing {
                    return Ok(false.encode(env));
                }
                let (kind, id) = metadata(Some(&raw))?;
                self.replace(target, &dst, None)?;
                if kind == Kind::String || !copy {
                    // Generation prefixes are independent of the key and database.
                    self.writes.put(name, raw).map_err(io_error)?;
                    if !copy {
                        self.writes.delete(source).map_err(io_error)?;
                    }
                } else {
                    let (_, new_id) = self.collection_id(&name)?;
                    let from = prefix(id);
                    let to = prefix(new_id);
                    self.copy_rows(&from, &to)?;
                    self.put_root(&name, new_id, &raw[9..])?;
                }
            }
            Command::Hmset(key, pairs) => {
                let mut added = 0usize;
                for (field, value) in pairs {
                    let result =
                        self.stage(env, number, Command::Hset(key, field, value), replies)?;
                    if replies {
                        added += result.decode::<usize>()?;
                    }
                }
                return Ok(added.encode(env));
            }
            Command::Set(key, value) => self.replace(number, &key, Some(&value))?,
            Command::Del(keys) => {
                let mut removed = 0usize;
                for key in keys {
                    if replies && self.kind(&root(number, &key))?.0 != Kind::Missing {
                        removed += 1;
                    }
                    self.replace(number, &key, None)?;
                }
                return Ok(removed.encode(env));
            }
            Command::Hset(key, field, value) => {
                if !matches!(&self.last_hash, Some((n,k,_)) if *n == number && k == key.as_slice())
                {
                    let name = root(number, &key);
                    let (kind, id) = self.collection_id(&name)?;
                    match kind {
                        Kind::Missing => self.put_root(&name, id, HASH)?,
                        Kind::Hash => (),
                        _ => return Err(failure(wrongtype())),
                    }
                    self.last_hash = Some((number, key.to_vec(), prefix(id)));
                }
                let (_, _, bytes) = self
                    .last_hash
                    .as_mut()
                    .ok_or_else(|| failure(invalid_data()))?;
                let len = bytes.len();
                bytes.extend(field.as_slice());
                let added = replies && self.writes.get_pinned(&*bytes).map_err(io_error)?.is_none();
                self.writes
                    .put(&*bytes, value.as_slice())
                    .map_err(io_error)?;
                bytes.truncate(len);
                return Ok(usize::from(added).encode(env));
            }
            other => return self.collection(env, number, other, replies),
        }
        Ok(true.encode(env))
    }
}

#[rustler::nif(name = "rocks_reset", schedule = "DirtyIo")]
fn reset(store: ResourceArc<Store>, marker: Binary) -> NifResult<Atom> {
    let mut guard = store.db.write();
    let db = guard.as_ref().ok_or_else(|| failure(closed()))?;
    let mut options = WriteOptions::default();
    options.set_sync(true);
    let result = db
        .put_opt(RESET, marker.as_slice(), &options)
        .map_err(io_error)
        .and_then(|_| finish_reset(db, marker.as_slice()));
    if result.is_err() {
        guard.take();
    }
    result?;
    Ok(ok())
}

// Range deletion runs outside the transaction. Reopen repeats it until the
// checkpoint and the removal of the reset marker commit together.
fn open_db(opts: &Options, path: impl AsRef<std::path::Path>) -> NifResult<DB> {
    let db = DB::open_cf(opts, path, ["default"]).map_err(|error| {
        if error.to_string().contains("lock hold by current process") {
            rustler::atoms! { locked }
            failure(locked())
        } else {
            io_error(error)
        }
    })?;
    if let Some(marker) = db.get(RESET).map_err(io_error)? {
        finish_reset(&db, &marker)?;
    }
    if db.get(NEXT_DB).map_err(io_error)?.is_none() {
        let mut it = db.raw_iterator();
        it.seek_to_first();
        it.status().map_err(io_error)?;
        if it.valid() {
            return Err(failure(invalid_data()));
        }
        db.put(NEXT_DB, 0u32.to_be_bytes()).map_err(io_error)?;
    }
    Ok(db)
}

fn finish_reset(db: &DB, marker: &[u8]) -> NifResult<()> {
    let cf = db
        .cf_handle("default")
        .ok_or_else(|| failure(invalid_data()))?;
    let mut options = WriteOptions::default();
    options.set_sync(true);
    db.delete_range_cf_opt(cf, [1], [5], &options)
        .map_err(io_error)?;
    db.delete_range_cf_opt(cf, NEXT_DB, &[0, 4], &options)
        .map_err(io_error)?;
    let tx = db.transaction_opt(&options, &Default::default());
    tx.put(NEXT_DB, 0u32.to_be_bytes()).map_err(io_error)?;
    tx.put(MARKER, marker).map_err(io_error)?;
    tx.delete(RESET).map_err(io_error)?;
    tx.commit().map_err(io_error)
}

#[test]
fn retired_generation_is_reclaimed_after_restart_and_old_snapshots_remain_valid() {
    let path = std::env::temp_dir().join(format!("rocks-retired-{}", std::process::id()));
    std::fs::create_dir(&path).unwrap();
    let mut opts = Options::default();
    opts.create_if_missing(true);
    let old = prefix(1);
    let new = prefix(2);
    let field = |p: &[u8]| [p, b"field"].concat();
    {
        let db = open_db(&opts, &path).unwrap();
        db.put(field(&old), b"old").unwrap();
        db.put(field(&new), b"new").unwrap();
        db.put([&[4][..], &old].concat(), []).unwrap();
    }
    let db = open_db(&opts, &path).unwrap();
    let snapshot = db.snapshot();
    assert!(reclaim_one(&db).unwrap());
    assert!(!reclaim_one(&db).unwrap());
    assert_eq!(snapshot.get(field(&old)).unwrap().unwrap(), b"old");
    assert!(db.get(field(&old)).unwrap().is_none());
    assert_eq!(db.get(field(&new)).unwrap().unwrap(), b"new");
    drop(snapshot);
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn reopen_completes_interrupted_reset_once() {
    let path = std::env::temp_dir().join(format!("rocks-reset-{}", std::process::id()));
    std::fs::create_dir(&path).unwrap();
    let mut opts = Options::default();
    opts.create_if_missing(true);
    {
        let db = open_db(&opts, &path).unwrap();
        db.put(MARKER, b"old").unwrap();
        db.put([1], b"root").unwrap();
        db.put([2], b"field").unwrap();
        db.put(RESET, b"rebuilding").unwrap();
    }
    {
        let db = open_db(&opts, &path).unwrap();
        assert_eq!(db.get(MARKER).unwrap().unwrap(), b"rebuilding");
        for key in [RESET, &[1], &[2]] {
            assert!(db.get(key).unwrap().is_none());
        }
        db.put([1], b"new").unwrap();
    }
    let db = open_db(&opts, &path).unwrap();
    assert_eq!(db.get([1]).unwrap().unwrap(), b"new");
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

fn apply<'a>(
    env: Env<'a>,
    batch: &mut Batch,
    number: u64,
    command: Command<'a>,
    last: &mut Option<(u64, u32)>,
    replies: bool,
) -> NifResult<Term<'a>> {
    match command {
        Command::ClearDb(n) => batch.clear_db(n)?,
        Command::ClearAll(0) => {
            let mut it = batch.writes.raw_iterator();
            it.seek(DATABASES);
            let mut ids = Vec::new();
            while let Some(k) = it.key().and_then(|k| k.strip_prefix(DATABASES)) {
                ids.push(match k.len() {
                    4 => u64::from(decode_id(k)?),
                    _ => u64::from_be_bytes(k.try_into().map_err(|_| failure(invalid_data()))?),
                });
                it.next();
            }
            it.status().map_err(io_error)?;
            drop(it);
            for id in ids {
                batch.clear_db(id)?;
            }
        }
        Command::Exchange(a, b) => {
            let (x, y) = (batch.resolve(a)?, batch.resolve(b)?);
            batch
                .writes
                .put(mapping(a), y.to_be_bytes())
                .map_err(io_error)?;
            batch
                .writes
                .put(mapping(b), x.to_be_bytes())
                .map_err(io_error)?;
        }
        command => {
            let id = match *last {
                Some((n, id)) if n == number => id,
                _ => batch.resolve(number)?,
            };
            *last = Some((number, id));
            return batch.stage(env, id, command, replies);
        }
    }
    *last = None;
    batch.last_hash = None;
    Ok(true.encode(env))
}

fn begin<'db>(db: &'db DB, write: &WriteOptions) -> Batch<'db> {
    let mut options = rocksdb::OptimisticTransactionOptions::default();
    options.set_snapshot(true);
    Batch {
        writes: db.transaction_opt(write, &options),
        last_hash: None,
        generation: db.latest_sequence_number(),
        retired: false,
    }
}

#[test]
fn overlapping_commits_conflict_and_readers_keep_their_snapshot() {
    let path = std::env::temp_dir().join(format!("rocks-conflict-{}", std::process::id()));
    let mut opts = Options::default();
    opts.create_if_missing(true);
    {
        let db = open_db(&opts, &path).unwrap();
        db.put(MARKER, b"initial").unwrap();
        let reader = begin(&db, &WriteOptions::default());
        let first = begin(&db, &WriteOptions::default());
        let second = begin(&db, &WriteOptions::default());
        first.writes.put(MARKER, b"first").unwrap();
        first.writes.commit().unwrap();
        assert_eq!(
            reader.writes.snapshot().get(MARKER).unwrap().unwrap(),
            b"initial"
        );
        second.writes.put(MARKER, b"second").unwrap();
        second.writes.put(b"other", b"value").unwrap();
        assert_eq!(
            second.writes.commit().unwrap_err().kind(),
            rocksdb::ErrorKind::Busy
        );
        assert_eq!(db.get(MARKER).unwrap().unwrap(), b"first");
        assert!(db.get(b"other").unwrap().is_none());
    }
    std::fs::remove_dir_all(path).unwrap();
}

#[rustler::nif(name = "rocks_commit", schedule = "DirtyIo")]
fn commit<'a>(
    env: Env<'a>,
    store: ResourceArc<Store>,
    ops: Vec<(u64, Term<'a>)>,
    marker: Binary,
    sync: bool,
) -> NifResult<Atom> {
    let guard = store.db.read();
    let db = guard.as_ref().ok_or_else(|| failure(closed()))?;
    let mut options = WriteOptions::default();
    options.set_sync(sync);
    let mut batch = begin(db, &options);
    let mut last = None;
    for (number, term) in ops {
        transaction::command(env, &mut batch, number, term, &mut last, false)?;
    }
    finish(&store, batch, &marker)?;
    Ok(ok())
}

fn finish(store: &Store, batch: Batch, marker: &[u8]) -> NifResult<()> {
    batch.writes.put(MARKER, marker).map_err(io_error)?;
    batch.writes.commit().map_err(|err| match err.kind() {
        rocksdb::ErrorKind::Busy | rocksdb::ErrorKind::TryAgain => {
            rustler::atoms! { conflict }
            failure(conflict())
        }
        _ => io_error(err),
    })?;
    if batch.retired {
        let _ = store.reclaim.try_send(());
    }
    Ok(())
}
