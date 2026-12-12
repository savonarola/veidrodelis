use crate::{atoms, read_commands, write_commands, StorageInner, TStorage};
use ordered_float::OrderedFloat;
use rustler::{types::list::ListIterator, Atom, Binary, Encoder, Env, Term};
use smallvec::SmallVec;

// Point writes skip command decoding. Use the same fallback as batches when busy.
#[rustler::nif]
fn try_incr<'a>(env: Env<'a>, store: &TStorage, db: u64, key: Binary<'a>) -> Term<'a> {
    let Some(mut inner) = store.data.try_write() else {
        return atoms::busy().encode(env);
    };
    inner.incr(db, &key).encode(env)
}

#[rustler::nif]
fn try_set<'a>(
    env: Env<'a>,
    store: &TStorage,
    db: u64,
    key: Binary<'a>,
    value: Binary<'a>,
) -> Term<'a> {
    let Some(mut inner) = store.data.try_write() else {
        return atoms::busy().encode(env);
    };
    if inner.read_db(db).get(&key).is_err() {
        return atoms::busy().encode(env);
    }
    inner.set(db, &key, &value);
    (atoms::ok(), true).encode(env)
}

#[rustler::nif]
fn try_write<'a>(env: Env<'a>, store: &TStorage, db: u64, input: Term<'a>) -> Term<'a> {
    let Some(mut inner) = store.data.try_write() else {
        return atoms::busy().encode(env);
    };
    if !input.is_list() {
        return match scalar(Some(&inner), db, input) {
            Some(cmd) => cmd.apply(env, &mut inner, db).encode(env),
            None => atoms::busy().encode(env),
        };
    }
    // Check the whole batch before applying anything. A retry must never replay a write.
    let mut batch = SmallVec::<[_; 16]>::new();
    let mut tail = input;
    while let Ok((cmd, rest)) = tail.list_get_cell() {
        if batch.len() >= 64 {
            return atoms::busy().encode(env);
        }
        let Some(cmd) = scalar(Some(&inner), db, cmd) else {
            return atoms::busy().encode(env);
        };
        batch.push(cmd);
        tail = rest;
    }
    if tail.list_length().is_err() {
        return (atoms::error(), INVALID).encode(env);
    }
    let results = batch
        .iter()
        .map(|cmd| cmd.apply(env, &mut inner, db).encode(env))
        .collect();
    (atoms::ok(), read_commands::list(env, &results)).encode(env)
}

const INVALID: &str = "invalid write command or arguments";

enum Scalar<'a> {
    Set(&'a [u8], &'a [u8]),
    SetNx(&'a [u8], &'a [u8]),
    Del(&'a [u8]),
    Incr(&'a [u8], i64),
    HSet(&'a [u8], &'a [u8], &'a [u8]),
    HIncr(&'a [u8], &'a [u8], i64),
}

impl Scalar<'_> {
    fn apply<'a>(
        &self,
        env: Env<'a>,
        inner: &mut StorageInner,
        db: u64,
    ) -> Result<Term<'a>, &'static str> {
        Ok(match *self {
            Self::Set(k, v) => {
                inner.set(db, k, v);
                true.encode(env)
            }
            Self::SetNx(k, v) => inner.setnx(db, k, v).encode(env),
            Self::Del(k) => inner.del(db, k).encode(env),
            Self::Incr(k, n) => inner.incrby(db, k, n)?.encode(env),
            Self::HSet(k, f, v) => inner.hset(db, k, f, v)?.encode(env),
            Self::HIncr(k, f, n) => inner.hincrby(db, k, f, n)?.encode(env),
        })
    }
}

// Replacing a collection can free an arbitrary number of elements. Run that
// and large copies on a dirty scheduler, along with variable-length commands.
fn scalar<'a>(fast: Option<&StorageInner>, db: u64, cmd: Term<'a>) -> Option<Scalar<'a>> {
    let small = |b: Binary<'a>| (fast.is_none() || b.len() <= 4096).then_some(b.as_slice());
    let replaceable = |k: &[u8]| fast.is_none_or(|inner| inner.read_db(db).get(k).is_ok());
    if let Ok((op, key, value)) = cmd.decode::<(Atom, Binary, Term)>() {
        let k = small(key)?;
        if op == atoms::set() && replaceable(k) {
            return Some(Scalar::Set(k, small(value.decode().ok()?)?));
        }
        if op == atoms::setnx() {
            return Some(Scalar::SetNx(k, small(value.decode().ok()?)?));
        }
        if op == atoms::incrby() {
            return Some(Scalar::Incr(k, value.decode().ok()?));
        }
        return None;
    }
    if let Ok((op, key)) = cmd.decode::<(Atom, Binary)>() {
        let k = small(key)?;
        if op == atoms::incr() {
            return Some(Scalar::Incr(k, 1));
        }
        if op == atoms::del() && replaceable(k) {
            return Some(Scalar::Del(k));
        }
        return None;
    }
    if let Ok((op, key, field, value)) = cmd.decode::<(Atom, Binary, Binary, Term)>() {
        if op == atoms::hincrby() {
            return Some(Scalar::HIncr(
                small(key)?,
                small(field)?,
                value.decode().ok()?,
            ));
        }
        if op == atoms::hset() {
            return Some(Scalar::HSet(
                small(key)?,
                small(field)?,
                small(value.decode().ok()?)?,
            ));
        }
    }
    None
}

#[rustler::nif(schedule = "DirtyCpu")]
fn write_wait<'a>(env: Env<'a>, store: &TStorage, db: u64, input: Term<'a>) -> Term<'a> {
    if input.is_list() && input.list_length().is_err() {
        return (atoms::error(), INVALID).encode(env);
    }
    run(env, &mut store.data.write(), db, input)
}

fn run<'a>(env: Env<'a>, inner: &mut StorageInner, db: u64, input: Term<'a>) -> Term<'a> {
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
    if let Some(command) = scalar(None, db, cmd) {
        return command.apply(env, inner, db);
    }
    if let Ok((op, key, arg)) = cmd.decode::<(Atom, Binary, Term)>() {
        arg.list_length().map_err(|_| INVALID)?;
        if op == atoms::zadd() {
            let items = arg.decode::<Vec<(Term, Binary)>>().map_err(|_| INVALID)?;
            if items.is_empty() {
                return Err(INVALID);
            }
            let mut pairs = Vec::with_capacity(items.len());
            for (score, member) in &items {
                let score = score
                    .decode::<i64>()
                    .map(|n| n as f64)
                    .or_else(|_| write_commands::decode_score(*score))
                    .map_err(|_| INVALID)?;
                if score.is_nan() {
                    return Err(INVALID);
                }
                pairs.push((OrderedFloat(score), member.as_slice()));
            }
            return Ok(inner.zadd(db, &key, &pairs, &[])?.encode(env));
        }
        let values = arg.decode::<Vec<Binary>>().map_err(|_| INVALID)?;
        if values.is_empty() {
            return Err(INVALID);
        }
        let values: SmallVec<[&[u8]; 8]> = values.iter().map(|b| b.as_slice()).collect();
        let count = if op == atoms::sadd() {
            inner.sadd(db, &key, &values)
        } else if op == atoms::srem() {
            inner.srem(db, &key, &values)
        } else if op == atoms::lpush() {
            inner.lpush(db, &key, &values)
        } else if op == atoms::rpush() {
            inner.rpush(db, &key, &values)
        } else if op == atoms::hdel() {
            inner.hdel(db, &key, &values)
        } else if op == atoms::zrem() {
            inner.zrem(db, &key, &values)
        } else {
            return Err(INVALID);
        };
        return Ok(count?.encode(env));
    }
    if let Ok((op, key)) = cmd.decode::<(Atom, Binary)>() {
        let item = if op == atoms::lpop() {
            inner.lpop(db, &key)
        } else if op == atoms::rpop() {
            inner.rpop(db, &key)
        } else {
            return Err(INVALID);
        };
        return Ok(item?
            .map(|v| read_commands::field_binary(env, &v))
            .encode(env));
    }
    Err(INVALID)
}
