use crate::{atoms, mutations, read_commands, StorageInner};
use rustler::{types::list::ListIterator, Atom, Binary, Encoder, Env, Term};

enum Scalar<'a> {
    Set(&'a [u8], &'a [u8]),
    SetNx(&'a [u8], &'a [u8]),
    Del(&'a [u8]),
    Incr(&'a [u8], i64),
    HSet(&'a [u8], &'a [u8], &'a [u8]),
    HSetNx(&'a [u8], &'a [u8], &'a [u8]),
    HDel(&'a [u8], &'a [u8]),
    HIncr(&'a [u8], &'a [u8], i64),
    SAdd(&'a [u8], &'a [u8]),
    SRem(&'a [u8], &'a [u8]),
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
            Self::HSetNx(k, f, v) => inner.hsetnx(db, k, f, v)?.encode(env),
            Self::HDel(k, f) => inner.hdel(db, k, &[f])?.encode(env),
            Self::HIncr(k, f, n) => inner.hincrby(db, k, f, n)?.encode(env),
            Self::SAdd(k, m) => inner.sadd(db, k, &[m])?.encode(env),
            Self::SRem(k, m) => inner.srem(db, k, &[m])?.encode(env),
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
        return command.apply(env, inner, db);
    }
    mutations::execute(env, inner, db, cmd)
}
