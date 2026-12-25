use crate::{atoms, mutations, read_commands, storage::StorageValue, StorageInner};
use rustler::{types::list::ListIterator, Atom, Binary, Encoder, Env, Term};
use smallvec::SmallVec;

const MAX_COMMANDS: usize = 8;
const MAX_BYTES: usize = 4096;

type Scalar<'a> = Command<&'a [u8]>;

#[derive(Clone, Copy)]
enum Command<T> {
    Set(T, T),
    SetNx(T, T),
    Del(T),
    Incr(T, i64),
    HSet(T, T, T),
    HSetNx(T, T, T),
    HDel(T, T),
    HIncr(T, T, i64),
    SAdd(T, T),
    SRem(T, T),
}

impl<T> Command<T> {
    fn map<U>(self, mut f: impl FnMut(T) -> U) -> Command<U> {
        match self {
            Self::Set(k, v) => Command::Set(f(k), f(v)),
            Self::SetNx(k, v) => Command::SetNx(f(k), f(v)),
            Self::Del(k) => Command::Del(f(k)),
            Self::Incr(k, n) => Command::Incr(f(k), n),
            Self::HSet(k, field, v) => Command::HSet(f(k), f(field), f(v)),
            Self::HSetNx(k, field, v) => Command::HSetNx(f(k), f(field), f(v)),
            Self::HDel(k, field) => Command::HDel(f(k), f(field)),
            Self::HIncr(k, field, n) => Command::HIncr(f(k), f(field), n),
            Self::SAdd(k, m) => Command::SAdd(f(k), f(m)),
            Self::SRem(k, m) => Command::SRem(f(k), f(m)),
        }
    }
}

// Bound decoding on normal schedulers and keep large binaries in the saved term.
const MAX_QUEUED_COMMANDS: usize = 256;
const MAX_QUEUED_BYTES_PER_COMMAND: usize = 192;
const _: () = assert!(MAX_QUEUED_COMMANDS * MAX_QUEUED_BYTES_PER_COMMAND <= u16::MAX as usize);

#[derive(Clone, Copy)]
struct Span {
    start: u16,
    end: u16,
}

enum Commands {
    Single(Command<Span>),
    List(Vec<Command<Span>>),
}

pub(crate) struct Batch {
    commands: Commands,
    bytes: SmallVec<[u8; 32]>,
}

impl Batch {
    pub(crate) fn new(input: Term, weight: usize) -> Option<Self> {
        if weight > MAX_QUEUED_COMMANDS {
            return None;
        }
        let mut bytes = SmallVec::<[u8; 32]>::with_capacity(weight * 16);
        let mut pack = |term| {
            let command = scalar(term)?;
            let (key, payload) = command.key_and_payload_size();
            if key.len() + payload > MAX_QUEUED_BYTES_PER_COMMAND {
                return None;
            }
            Some(command.map(|arg| {
                let start = bytes.len() as u16;
                bytes.extend_from_slice(arg);
                Span {
                    start,
                    end: bytes.len() as u16,
                }
            }))
        };
        let commands = if input.is_list() {
            let mut commands = Vec::with_capacity(weight);
            let mut previous = None;
            for term in input.decode::<ListIterator>().ok()? {
                // Repeated references to the same tuple can share argument spans.
                // Compare handles only within this submission's environment.
                let command = match previous {
                    Some((handle, command)) if handle == term.as_c_arg() => command,
                    _ => pack(term)?,
                };
                previous = Some((term.as_c_arg(), command));
                commands.push(command);
            }
            Commands::List(commands)
        } else {
            Commands::Single(pack(input)?)
        };
        Some(Self { commands, bytes })
    }

    pub(crate) fn run(&self, inner: &mut StorageInner, db: u64) -> Replies {
        let bytes = self.bytes.as_slice();
        let mut run = |command: &Command<Span>| {
            command
                .map(|span| &bytes[span.start as usize..span.end as usize])
                .run(inner, db)
        };
        match &self.commands {
            Commands::Single(command) => Replies::Single(run(command)),
            Commands::List(commands) => Replies::List(commands.iter().map(run).collect()),
        }
    }
}

pub(crate) enum Replies {
    Single(Result<Reply, &'static str>),
    List(Vec<Result<Reply, &'static str>>),
}

impl Encoder for Replies {
    fn encode<'a>(&self, env: Env<'a>) -> Term<'a> {
        match self {
            Self::Single(result) => result.encode(env),
            Self::List(results) => {
                let list = results
                    .iter()
                    .rfold(Term::list_new_empty(env), |tail, result| {
                        tail.list_prepend(result)
                    });
                (atoms::ok(), list).encode(env)
            }
        }
    }
}

pub(crate) enum Reply {
    Bool(bool),
    Int(i64),
    Count(usize),
}

impl Encoder for Reply {
    fn encode<'a>(&self, env: Env<'a>) -> Term<'a> {
        match self {
            Self::Bool(value) => value.encode(env),
            Self::Int(value) => value.encode(env),
            Self::Count(value) => value.encode(env),
        }
    }
}

impl Scalar<'_> {
    fn key_and_payload_size(&self) -> (&[u8], usize) {
        match *self {
            Self::Set(k, v)
            | Self::SetNx(k, v)
            | Self::HDel(k, v)
            | Self::HIncr(k, v, _)
            | Self::SAdd(k, v)
            | Self::SRem(k, v) => (k, v.len()),
            Self::HSet(k, f, v) | Self::HSetNx(k, f, v) => (k, f.len() + v.len()),
            Self::Del(k) | Self::Incr(k, _) => (k, 0),
        }
    }

    fn bounded(&self, inner: &StorageInner, db: u64, count: usize) -> bool {
        let (key, bytes) = self.key_and_payload_size();
        if key.len() + bytes > MAX_BYTES {
            return false;
        }
        let Some(map) = inner.map.get(&db) else {
            return true;
        };
        let room = map.can_insert_without_large_resize(count);
        if !room && count > 1 {
            return false;
        }
        // Replacing a collection can free arbitrarily many entries. Parsing
        // a counter can scan its entire previous value.
        match (self, map.get(key)) {
            (_, None) => room,
            (Self::Set(..) | Self::Del(..) | Self::Incr(..), Some(StorageValue::String(v))) => {
                v.len() <= MAX_BYTES
            }
            (Self::Set(..) | Self::Del(..), _) => false,
            (Self::HSet(..) | Self::HSetNx(..) | Self::HIncr(..), Some(StorageValue::Hash(h))) => {
                room && h.can_insert_without_large_resize(count)
                    && match *self {
                        Self::HIncr(_, field, _) => {
                            h.get(field).is_none_or(|v| v.as_slice().len() <= MAX_BYTES)
                        }
                        _ => true,
                    }
            }
            _ => room,
        }
    }

    fn run(&self, inner: &mut StorageInner, db: u64) -> Result<Reply, &'static str> {
        Ok(match *self {
            Self::Set(k, v) => {
                inner.set(db, k, v);
                Reply::Bool(true)
            }
            Self::SetNx(k, v) => Reply::Bool(inner.setnx(db, k, v)),
            Self::Del(k) => Reply::Count(inner.del(db, k)),
            Self::Incr(k, n) => Reply::Int(inner.incrby(db, k, n)?),
            Self::HSet(k, f, v) => Reply::Count(inner.hset(db, k, f, v)?),
            Self::HSetNx(k, f, v) => Reply::Bool(inner.hsetnx(db, k, f, v)?),
            Self::HDel(k, f) => Reply::Count(inner.hdel(db, k, &[f])?),
            Self::HIncr(k, f, n) => Reply::Int(inner.hincrby(db, k, f, n)?),
            Self::SAdd(k, m) => Reply::Count(inner.sadd(db, k, &[m])?),
            Self::SRem(k, m) => Reply::Count(inner.srem(db, k, &[m])?),
        })
    }
}

fn scalar<'a>(cmd: Term<'a>) -> Option<Scalar<'a>> {
    if let Ok((op, key, value)) = cmd.decode::<(Atom, Binary, Term)>() {
        let k = key.as_slice();
        if op == atoms::set() {
            return Some(Scalar::Set(k, value.decode::<Binary>().ok()?.as_slice()));
        }
        if op == atoms::setnx() {
            return Some(Scalar::SetNx(k, value.decode::<Binary>().ok()?.as_slice()));
        }
        if op == atoms::incrby() {
            return Some(Scalar::Incr(k, value.decode().ok()?));
        }
        if op == atoms::decrby() {
            return Some(Scalar::Incr(k, value.decode::<i64>().ok()?.checked_neg()?));
        }
        if op == atoms::hdel() || op == atoms::sadd() || op == atoms::srem() {
            let (item, tail) = value.list_get_cell().ok()?;
            if !tail.is_empty_list() {
                return None;
            }
            let item = item.decode::<Binary>().ok()?.as_slice();
            return Some(if op == atoms::hdel() {
                Scalar::HDel(k, item)
            } else if op == atoms::sadd() {
                Scalar::SAdd(k, item)
            } else {
                Scalar::SRem(k, item)
            });
        }
        return None;
    }
    if let Ok((op, key)) = cmd.decode::<(Atom, Binary)>() {
        let k = key.as_slice();
        if op == atoms::incr() {
            return Some(Scalar::Incr(k, 1));
        }
        if op == atoms::decr() {
            return Some(Scalar::Incr(k, -1));
        }
        if op == atoms::del() || op == atoms::unlink() {
            return Some(Scalar::Del(k));
        }
        return None;
    }
    if let Ok((op, key, field, value)) = cmd.decode::<(Atom, Binary, Binary, Term)>() {
        if op == atoms::hincrby() {
            return Some(Scalar::HIncr(
                key.as_slice(),
                field.as_slice(),
                value.decode().ok()?,
            ));
        }
        if op == atoms::hset() || op == atoms::hsetnx() {
            let k = key.as_slice();
            let f = field.as_slice();
            let v = value.decode::<Binary>().ok()?.as_slice();
            return Some(if op == atoms::hset() {
                Scalar::HSet(k, f, v)
            } else {
                Scalar::HSetNx(k, f, v)
            });
        }
    }
    None
}

pub(crate) fn try_run<'a>(
    env: Env<'a>,
    inner: &mut StorageInner,
    db: u64,
    mut input: Term<'a>,
) -> Option<Term<'a>> {
    if input.is_tuple() {
        let cmd = scalar(input)?;
        return cmd
            .bounded(inner, db, 1)
            .then(|| cmd.run(inner, db).encode(env));
    }
    // Check the whole list before mutating anything. A fallback replays it
    // from the beginning, including commands that would return errors.
    let mut commands = SmallVec::<[_; MAX_COMMANDS]>::new();
    while !input.is_empty_list() {
        if commands.len() == MAX_COMMANDS {
            return None;
        }
        let (term, tail) = input.list_get_cell().ok()?;
        commands.push(scalar(term)?);
        input = tail;
    }
    if !commands
        .iter()
        .all(|cmd| cmd.bounded(inner, db, commands.len()))
    {
        return None;
    }
    let results = commands
        .iter()
        .map(|cmd| cmd.run(inner, db).encode(env))
        .collect();
    Some((atoms::ok(), read_commands::list(env, &results)).encode(env))
}

pub(crate) fn run<'a>(
    env: Env<'a>,
    inner: &mut StorageInner,
    db: u64,
    input: Term<'a>,
) -> Term<'a> {
    if let Ok(commands) = input.decode::<ListIterator>() {
        let results = commands
            .map(|cmd| execute(env, inner, db, cmd).encode(env))
            .collect();
        (atoms::ok(), read_commands::list(env, &results)).encode(env)
    } else {
        execute(env, inner, db, input).encode(env)
    }
}

fn execute<'a>(
    env: Env<'a>,
    inner: &mut StorageInner,
    db: u64,
    cmd: Term<'a>,
) -> Result<Term<'a>, &'static str> {
    if let Some(command) = scalar(cmd) {
        return command.run(inner, db).map(|result| result.encode(env));
    }
    mutations::execute(env, inner, db, cmd)
}
