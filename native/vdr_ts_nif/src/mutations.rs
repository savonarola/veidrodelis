//! Standalone commands share validation and return values across Elixir and Lua.
use crate::read_commands;
use crate::storage::{Aggregate, BitfieldWrite, Bytes, Score, StorageInner, ZAddOption};
use mlua::{IntoLua, Lua, Value};
use ordered_float::OrderedFloat;
use rustler::{types::tuple, Binary, Encoder, Env, Term};
use std::borrow::Cow;
use std::ops::Bound;

const INVALID: &str = "invalid write command or arguments";
type Result<T> = std::result::Result<T, &'static str>;

pub const COMMANDS: &[&str] = &[
    "flushall",
    "flushdb",
    "swapdb",
    "copy",
    "move",
    "move_key",
    "rename",
    "renamenx",
    "del",
    "unlink",
    "mset",
    "msetex",
    "msetnx",
    "getset",
    "getdel",
    "decr",
    "decrby",
    "append",
    "setrange",
    "setbit",
    "bitop",
    "bitfield",
    "hset",
    "hmset",
    "hsetex",
    "hsetnx",
    "hgetdel",
    "hdel",
    "hincrbyfloat",
    "sadd",
    "srem",
    "smove",
    "sunionstore",
    "sinterstore",
    "sdiffstore",
    "lpush",
    "rpush",
    "lpushx",
    "rpushx",
    "lpop",
    "rpop",
    "lpop_count",
    "rpop_count",
    "lset",
    "ltrim",
    "lrem",
    "linsert",
    "lmove",
    "rpoplpush",
    "zadd",
    "zrem",
    "zincrby",
    "zpopmin",
    "zpopmax",
    "zremrangebyrank",
    "zremrangebyscore",
    "zremrangebylex",
    "zunionstore",
    "zinterstore",
    "zdiffstore",
    "zrangestore",
];

pub enum Arg<'a> {
    Bin(Cow<'a, [u8]>),
    Atom(String),
    Int(i64),
    Float(f64),
    Array(Vec<Arg<'a>>),
}

impl<'a> Arg<'a> {
    fn decode(t: Term<'a>, depth: u8) -> Result<Self> {
        if depth > 2 {
            return Err(INVALID);
        }
        if t.is_binary() {
            return Ok(Self::Bin(Cow::Borrowed(
                t.decode::<Binary>().map_err(|_| INVALID)?.as_slice(),
            )));
        }
        if t.is_atom() {
            return Ok(Self::Atom(t.atom_to_string().map_err(|_| INVALID)?));
        }
        if t.is_integer() {
            return Ok(Self::Int(t.decode().map_err(|_| INVALID)?));
        }
        if t.is_float() {
            return Ok(Self::Float(t.decode().map_err(|_| INVALID)?));
        }
        let decode = |v| Self::decode(v, depth + 1);
        if t.is_list() {
            t.list_length().map_err(|_| INVALID)?;
            return Ok(Self::Array(
                t.into_list_iterator()
                    .map_err(|_| INVALID)?
                    .map(decode)
                    .collect::<Result<_>>()?,
            ));
        }
        Ok(Self::Array(
            tuple::get_tuple(t)
                .map_err(|_| INVALID)?
                .into_iter()
                .map(decode)
                .collect::<Result<_>>()?,
        ))
    }

    pub fn bytes(&self) -> Result<&[u8]> {
        match self {
            Self::Bin(v) => Ok(v),
            _ => Err(INVALID),
        }
    }
    pub fn text(&self) -> Result<&str> {
        match self {
            Self::Atom(a) => Ok(a),
            _ => std::str::from_utf8(self.bytes()?).map_err(|_| INVALID),
        }
    }
    fn option(&self) -> Result<String> {
        Ok(self.text()?.to_ascii_lowercase())
    }
    fn choice(&self, yes: &str, no: &str) -> Result<bool> {
        let value = self.option()?;
        if value == yes {
            Ok(true)
        } else if value == no {
            Ok(false)
        } else {
            Err(INVALID)
        }
    }
    pub fn boolean(&self) -> Result<bool> {
        self.choice("true", "false")
    }
    pub fn int(&self) -> Result<i64> {
        match self {
            Self::Int(n) => Ok(*n),
            _ => Err(INVALID),
        }
    }
    pub fn unsigned<T: TryFrom<i64>>(&self) -> Result<T> {
        self.int()?.try_into().map_err(|_| INVALID)
    }
    pub fn score(&self) -> Result<f64> {
        match self {
            Self::Int(n) => Ok(*n as f64),
            Self::Float(n) if !n.is_nan() => Ok(*n),
            _ => match self.text()? {
                "pos_inf" | "infinity" | "+inf" => Ok(f64::INFINITY),
                "neg_inf" | "neg_infinity" | "-inf" => Ok(f64::NEG_INFINITY),
                _ => Err(INVALID),
            },
        }
    }
    pub fn array(&self) -> Result<&[Self]> {
        match self {
            Self::Array(v) => Ok(v),
            _ => Err(INVALID),
        }
    }
    pub fn items(&self) -> Result<&[Self]> {
        let items = self.array()?;
        if items.is_empty() {
            Err(INVALID)
        } else {
            Ok(items)
        }
    }
    pub fn strings(&self) -> Result<Vec<&[u8]>> {
        self.items()?.iter().map(Self::bytes).collect()
    }
    pub fn pairs(&self) -> Result<Vec<(&[u8], &[u8])>> {
        self.items()?
            .iter()
            .map(|item| {
                let [a, b] = item.array()? else {
                    return Err(INVALID);
                };
                Ok((a.bytes()?, b.bytes()?))
            })
            .collect()
    }
}

pub fn lua_args(args: mlua::MultiValue) -> mlua::Result<Vec<Arg<'static>>> {
    fn decode(v: Value, depth: u8, budget: &mut usize) -> mlua::Result<Arg<'static>> {
        if depth > 2 || *budget == 0 {
            return Err(mlua::Error::runtime(INVALID));
        }
        *budget -= 1;
        Ok(match v {
            Value::String(s) => Arg::Bin(Cow::Owned(s.as_bytes().to_vec())),
            Value::Boolean(b) => Arg::Atom(b.to_string()),
            Value::Nil => Arg::Atom("nil".into()),
            Value::Integer(n) => Arg::Int(n),
            Value::Number(n) if n.fract() == 0.0 && n.abs() < (1u64 << 63) as f64 => {
                Arg::Int(n as i64)
            }
            Value::Number(n) => Arg::Float(n),
            Value::Table(t) => {
                let mut values = Vec::new();
                for i in 1..=t.raw_len() {
                    values.push(decode(t.raw_get(i)?, depth + 1, budget)?);
                }
                Arg::Array(values)
            }
            _ => return Err(mlua::Error::runtime(INVALID)),
        })
    }
    let mut budget = 1_000_000;
    args.into_iter()
        .map(|v| decode(v, 0, &mut budget))
        .collect()
}

pub enum Reply {
    Bool(bool),
    Int(i64),
    Count(usize),
    Score(f64),
    Item(Option<Bytes>),
    Items(Vec<Option<Bytes>>),
    Fields(Vec<Option<i64>>),
    Scored(Vec<(Bytes, Score)>),
}

impl Reply {
    pub(crate) fn term<'a>(self, env: Env<'a>) -> Term<'a> {
        let binary = |v: Bytes| read_commands::field_binary(env, &v);
        match self {
            Self::Bool(b) => b.encode(env),
            Self::Int(n) => n.encode(env),
            Self::Count(n) => n.encode(env),
            Self::Score(n) => read_commands::encode_score(env, n),
            Self::Item(v) => v.map(binary).encode(env),
            Self::Items(v) => v
                .into_iter()
                .map(|v| v.map(binary))
                .collect::<Vec<_>>()
                .encode(env),
            Self::Fields(v) => v.encode(env),
            Self::Scored(v) => v
                .into_iter()
                .map(|(m, s)| (binary(m), read_commands::encode_score(env, s.0)))
                .collect::<Vec<_>>()
                .encode(env),
        }
    }

    pub fn into_lua(self, lua: &Lua) -> mlua::Result<Value> {
        let table = match self {
            Self::Bool(b) => return b.into_lua(lua),
            Self::Int(n) => return n.into_lua(lua),
            Self::Count(n) => return n.into_lua(lua),
            Self::Score(n) => return n.into_lua(lua),
            Self::Item(v) => {
                return v
                    .map(|v| lua.create_string(v.as_slice()))
                    .transpose()?
                    .into_lua(lua)
            }
            Self::Items(v) => {
                let t = lua.create_table_with_capacity(v.len(), 0)?;
                for (i, item) in v.into_iter().enumerate() {
                    t.raw_set(
                        i + 1,
                        match item {
                            Some(v) => Value::String(lua.create_string(v.as_slice())?),
                            None => Value::Boolean(false),
                        },
                    )?;
                }
                t
            }
            Self::Fields(v) => {
                let t = lua.create_table_with_capacity(v.len(), 0)?;
                for (i, item) in v.into_iter().enumerate() {
                    t.raw_set(
                        i + 1,
                        match item {
                            Some(n) => n.into_lua(lua)?,
                            None => Value::Boolean(false),
                        },
                    )?;
                }
                t
            }
            Self::Scored(v) => {
                let t = lua.create_table_with_capacity(v.len(), 0)?;
                for (i, (m, s)) in v.into_iter().enumerate() {
                    let pair = lua.create_table_with_capacity(2, 0)?;
                    pair.raw_set(1, lua.create_string(m.as_slice())?)?;
                    pair.raw_set(2, s.0)?;
                    t.raw_set(i + 1, pair)?;
                }
                t
            }
        };
        Ok(Value::Table(table))
    }
}

pub fn execute<'a>(env: Env<'a>, s: &mut StorageInner, db: u64, cmd: Term<'a>) -> Result<Term<'a>> {
    let (op, args) = decode(cmd)?;
    Ok(apply(s, db, &op, &args)?.term(env))
}

pub(crate) fn decode(cmd: Term<'_>) -> Result<(String, Vec<Arg<'_>>)> {
    let parts = tuple::get_tuple(cmd).map_err(|_| INVALID)?;
    let (name, args) = parts.split_first().ok_or(INVALID)?;
    let op = name.atom_to_string().map_err(|_| INVALID)?;
    let args = args
        .iter()
        .map(|t| Arg::decode(*t, 0))
        .collect::<Result<Vec<_>>>()?;
    Ok((op, args))
}

pub fn apply(s: &mut StorageInner, db: u64, op: &str, args: &[Arg]) -> Result<Reply> {
    use Reply::*;
    let exists = |db, key: &[u8]| s.map.get(&db).is_some_and(|m| m.contains_key(key));
    match (op, args) {
        ("flushall", []) => s.flushall()?,
        ("flushdb", []) => s.flushdb(db)?,
        ("swapdb", [other]) => s.swapdb(db, other.unsigned()?)?,
        ("swapdb", [a, b]) => s.swapdb(a.unsigned()?, b.unsigned()?)?,
        ("del" | "unlink", [keys]) => {
            let keys = if matches!(keys, Arg::Bin(_)) {
                vec![keys.bytes()?]
            } else {
                keys.strings()?
            };
            return Ok(Count(keys.into_iter().map(|k| s.del(db, k)).sum()));
        }
        ("copy", [src, dest, opts @ ..]) if opts.len() <= 2 => {
            let (src, dest) = (src.bytes()?, dest.bytes()?);
            let replace = opts.first().map(Arg::boolean).transpose()?.unwrap_or(false);
            let target = opts.get(1).map(Arg::unsigned).transpose()?.unwrap_or(db);
            if target == db && src == dest {
                return Err("source and destination are the same");
            }
            if !exists(db, src) || (!replace && exists(target, dest)) {
                return Ok(Bool(false));
            }
            s.copy_key(db, target, src, dest, replace)?;
        }
        ("move" | "move_key", [key, target, opts @ ..]) if opts.len() <= 1 => {
            let (key, target) = (key.bytes()?, target.unsigned()?);
            let replace = opts.first().map(Arg::boolean).transpose()?.unwrap_or(false);
            if target == db {
                return Err("source and destination are the same");
            }
            if !exists(db, key) || (!replace && exists(target, key)) {
                return Ok(Bool(false));
            }
            s.move_key(db, target, key)?;
        }
        ("rename" | "renamenx", [src, dest]) => {
            let (src, dest) = (src.bytes()?, dest.bytes()?);
            if !exists(db, src) {
                return Err("no such key");
            }
            if op == "renamenx" && exists(db, dest) {
                return Ok(Bool(false));
            }
            s.rename(db, src, dest)?;
        }
        ("mset" | "msetex" | "msetnx", [pairs]) => {
            let pairs = pairs.pairs()?;
            if op == "msetnx" && pairs.iter().any(|(k, _)| exists(db, k)) {
                return Ok(Bool(false));
            }
            s.mset(db, &pairs);
        }
        ("getset", [key, _]) | ("getdel", [key]) => {
            let key = key.bytes()?;
            let old = s.get(db, key)?.map(|v| Bytes::new(v));
            if op == "getset" {
                s.set(db, key, args[1].bytes()?);
            } else {
                s.del(db, key);
            }
            return Ok(Item(old));
        }
        ("decr", [k]) => return Ok(Int(s.incrby(db, k.bytes()?, -1)?)),
        ("decrby", [k, n]) => {
            let n = n.int()?.checked_neg().ok_or("decrement would overflow")?;
            return Ok(Int(s.incrby(db, k.bytes()?, n)?));
        }
        ("append", [k, v]) => {
            let k = k.bytes()?;
            s.append(db, k, v.bytes()?)?;
            return Ok(Count(s.get(db, k)?.map_or(0, Vec::len)));
        }
        ("setrange", [k, offset, v]) => {
            let (k, offset, v) = (k.bytes()?, offset.unsigned::<usize>()?, v.bytes()?);
            if !v.is_empty() {
                if offset.saturating_add(v.len()) > 512 * 1024 * 1024 {
                    return Err("offset out of range");
                }
                s.setrange(db, k, offset, v)?;
            }
            return Ok(Count(s.get(db, k)?.map_or(0, Vec::len)));
        }
        ("setbit", [k, offset, bit]) => {
            let (k, n) = (k.bytes()?, offset.unsigned::<u32>()?);
            let old = s
                .get(db, k)?
                .and_then(|v| v.get((n / 8) as usize))
                .copied()
                .unwrap_or(0);
            s.setbit(db, k, n, bit.unsigned()?)?;
            return Ok(Int(i64::from((old >> (7 - n % 8)) & 1)));
        }
        ("bitop", [operation, dest, keys]) => {
            let dest = dest.bytes()?;
            s.bitop(
                db,
                &operation.text()?.to_ascii_uppercase(),
                dest,
                &keys.strings()?,
            )?;
            return Ok(Count(s.get(db, dest)?.map_or(0, Vec::len)));
        }
        ("bitfield", [k, ops]) => {
            let writes = bitfield_writes(ops)?;
            let mut results = Vec::with_capacity(writes.len());
            s.bitfield_results(db, k.bytes()?, writes, |r| results.push(r))?;
            return Ok(Fields(results));
        }
        ("hset", [k, f, v]) => return Ok(Count(s.hset(db, k.bytes()?, f.bytes()?, v.bytes()?)?)),
        ("hmset" | "hset", [k, pairs]) => {
            let k = k.bytes()?;
            let before = s.hlen(db, k)?;
            s.hmset(db, k, &pairs.pairs()?)?;
            return Ok(Count(s.hlen(db, k)? - before));
        }
        ("hsetex", [k, mode, pairs]) => {
            let (k, pairs) = (k.bytes()?, pairs.pairs()?);
            let mode = mode.option()?;
            if !matches!(mode.as_str(), "nil" | "nx" | "xx") {
                return Err(INVALID);
            }
            for (field, _) in &pairs {
                let present = s.hexists(db, k, field)?;
                if (mode == "nx" && present) || (mode == "xx" && !present) {
                    return Ok(Bool(false));
                }
            }
            s.hmset(db, k, &pairs)?;
        }
        ("hsetnx", [k, f, v]) => {
            let (k, f, v) = (k.bytes()?, f.bytes()?, v.bytes()?);
            return Ok(Bool(s.hsetnx(db, k, f, v)?));
        }
        ("hincrbyfloat", [k, f, delta]) => {
            let (k, f, delta) = (k.bytes()?, f.bytes()?, delta.score()?);
            return Ok(Score(s.hincrbyfloat(db, k, f, delta)?));
        }
        ("hgetdel", [k, fields]) => {
            let (k, fields) = (k.bytes()?, fields.strings()?);
            let mut values = Vec::with_capacity(fields.len());
            for f in fields {
                values.push(s.hget(db, k, f)?.cloned());
                s.hdel(db, k, &[f])?;
            }
            return Ok(Items(values));
        }
        ("hdel", [k, fields]) => return Ok(Count(s.hdel(db, k.bytes()?, &fields.strings()?)?)),
        ("sadd", [k, m]) => return Ok(Count(s.sadd(db, k.bytes()?, &m.strings()?)?)),
        ("srem", [k, m]) => return Ok(Count(s.srem(db, k.bytes()?, &m.strings()?)?)),
        ("smove", [src, dest, m]) => {
            let (src, dest, m) = (src.bytes()?, dest.bytes()?, m.bytes()?);
            if !s.sismember(db, src, m)? {
                return Ok(Bool(false));
            }
            s.scard(db, dest)?;
            if src != dest {
                s.smove(db, src, dest, m)?;
            }
        }
        ("sunionstore" | "sdiffstore" | "sinterstore", [dest, keys]) => {
            let (dest, keys) = (dest.bytes()?, keys.strings()?);
            match op {
                "sunionstore" => s.sunionstore(db, dest, &keys)?,
                "sdiffstore" => s.sdiffstore(db, dest, &keys)?,
                _ => s.sinterstore(db, dest, &keys)?,
            }
            return Ok(Count(s.scard(db, dest)?));
        }
        _ if op.starts_with('l') || op.starts_with('r') => return list(s, db, op, args),
        _ if op.starts_with('z') => return sorted(s, db, op, args),
        _ => return Err(INVALID),
    }
    Ok(Bool(true))
}

fn list(s: &mut StorageInner, db: u64, op: &str, args: &[Arg]) -> Result<Reply> {
    use Reply::*;
    let (key, args) = args.split_first().ok_or(INVALID)?;
    let k = key.bytes()?;
    Ok(match (op, args) {
        ("lpush", [v]) => Count(s.lpush(db, k, &v.strings()?)?),
        ("rpush", [v]) => Count(s.rpush(db, k, &v.strings()?)?),
        ("lpushx" | "rpushx", [v]) => {
            let v = v.strings()?;
            if op == "lpushx" {
                s.lpushx(db, k, &v)?;
            } else {
                s.rpushx(db, k, &v)?;
            }
            Count(s.llen(db, k)?)
        }
        ("lpop", []) => Item(s.lpop(db, k)?),
        ("rpop", []) => Item(s.rpop(db, k)?),
        ("lpop" | "lpop_count" | "rpop" | "rpop_count", [n]) => {
            let count = n.unsigned::<usize>()?.min(s.llen(db, k)?);
            let mut popped = Vec::with_capacity(count);
            for _ in 0..count {
                popped.push(if op.starts_with('l') {
                    s.lpop(db, k)?
                } else {
                    s.rpop(db, k)?
                });
            }
            Items(popped)
        }
        ("lrem", [n, v]) => {
            let len = s.llen(db, k)?;
            s.lrem(db, k, n.int()?, v.bytes()?)?;
            Count(len - s.llen(db, k)?)
        }
        ("ltrim", [a, b]) => {
            s.ltrim(db, k, a.int()?, b.int()?)?;
            Bool(true)
        }
        ("lset", [i, v]) => {
            let i = i.int()?;
            let len = s.llen(db, k)? as i64;
            if i < -len || i >= len {
                return Err("list index out of range");
            }
            s.lset(db, k, i, v.bytes()?)?;
            Bool(true)
        }
        ("linsert", [dir, pivot, v]) => Int(s.linsert(
            db,
            k,
            dir.choice("before", "after")?,
            pivot.bytes()?,
            v.bytes()?,
        )?),
        ("lmove", [dest, _, _]) | ("rpoplpush", [dest]) => {
            let dest = dest.bytes()?;
            let (from, to) = if op == "lmove" {
                (
                    args[1].choice("left", "right")?,
                    args[2].choice("left", "right")?,
                )
            } else {
                (false, true)
            };
            let index = if from { 0 } else { -1 };
            let item = s.lrange(db, k, index, index)?.next().cloned();
            if item.is_some() {
                s.llen(db, dest)?;
                s.lmove(db, k, dest, from, to)?;
            }
            Item(item)
        }
        _ => return Err(INVALID),
    })
}

fn bound<T>(arg: &Arg, parse: impl Fn(&Arg) -> Result<T>) -> Result<Bound<T>> {
    if matches!(arg.text(), Ok("unbounded")) {
        return Ok(Bound::Unbounded);
    }
    if let Arg::Array(parts) = arg {
        let [kind, value] = parts.as_slice() else {
            return Err(INVALID);
        };
        return match kind.text()? {
            "included" => Ok(Bound::Included(parse(value)?)),
            "excluded" => Ok(Bound::Excluded(parse(value)?)),
            _ => Err(INVALID),
        };
    }
    Ok(Bound::Included(parse(arg)?))
}

fn sorted(s: &mut StorageInner, db: u64, op: &str, args: &[Arg]) -> Result<Reply> {
    let (key, args) = args.split_first().ok_or(INVALID)?;
    let k = key.bytes()?;
    let score = |a: &Arg| a.score().map(OrderedFloat);
    let lex = |a: &Arg| a.bytes().map(Bytes::new);
    match (op, args) {
        ("zadd", [members, rest @ ..]) if rest.len() <= 1 => {
            let mut pairs = Vec::new();
            for item in members.items()? {
                let [n, m] = item.array()? else {
                    return Err(INVALID);
                };
                pairs.push((score(n)?, m.bytes()?));
            }
            use ZAddOption::*;
            let mut opts = Vec::new();
            for opt in rest
                .first()
                .map(Arg::array)
                .transpose()?
                .unwrap_or_default()
            {
                opts.push(match opt.option()?.as_str() {
                    "nx" => NX,
                    "xx" => XX,
                    "gt" => GT,
                    "lt" => LT,
                    "ch" => CH,
                    "incr" => INCR,
                    _ => return Err(INVALID),
                });
            }
            let incr = opts.contains(&INCR);
            if (incr && pairs.len() != 1)
                || (opts.contains(&GT) && opts.contains(&LT))
                || (opts.contains(&NX)
                    && (opts.contains(&XX) || opts.contains(&GT) || opts.contains(&LT)))
            {
                return Err("invalid ZADD options");
            }
            if opts.contains(&XX) && s.zcard(db, k)? == 0 {
                return Ok(if incr {
                    Reply::Item(None)
                } else {
                    Reply::Count(0)
                });
            }
            if incr && !opts.contains(&NX) {
                check_increment(s, db, k, pairs[0].1, pairs[0].0)?;
            }
            let n = s.zadd(db, k, &pairs, &opts)?;
            if incr {
                if n == 0 {
                    return Ok(Reply::Item(None));
                }
                return Ok(Reply::Score(s.zscore(db, k, pairs[0].1)?.ok_or(INVALID)?.0));
            }
            return Ok(Reply::Count(n));
        }
        ("zrem", [members]) => return Ok(Reply::Count(s.zrem(db, k, &members.strings()?)?)),
        ("zincrby", [n, m]) => {
            let (n, m) = (score(n)?, m.bytes()?);
            let new = check_increment(s, db, k, m, n)?;
            s.zincrby(db, k, n, m)?;
            return Ok(Reply::Score(new));
        }
        ("zpopmin" | "zpopmax", opts) if opts.len() <= 1 => {
            let n = opts
                .first()
                .map(Arg::unsigned::<usize>)
                .transpose()?
                .unwrap_or(1);
            let mut members = Vec::new();
            s.zpop(db, k, n, op == "zpopmax", |m, score| {
                members.push((m.clone(), score))
            })?;
            return Ok(Reply::Scored(members));
        }
        ("zremrangebyrank" | "zremrangebyscore" | "zremrangebylex", [a, b]) => {
            let old = s.zcard(db, k)?;
            match op {
                "zremrangebyrank" => s.zremrangebyrank(db, k, a.int()?, b.int()?)?,
                "zremrangebyscore" => {
                    s.zremrangebyscore(db, k, bound(a, score)?, bound(b, score)?)?
                }
                _ => s.zremrangebylex(db, k, bound(a, lex)?, bound(b, lex)?)?,
            }
            return Ok(Reply::Count(old - s.zcard(db, k)?));
        }
        ("zunionstore" | "zinterstore", [keys, opts @ ..]) if opts.len() <= 2 => {
            let keys = keys.strings()?;
            let weights = opts
                .first()
                .map(Arg::array)
                .transpose()?
                .unwrap_or_default()
                .iter()
                .map(Arg::score)
                .collect::<Result<Vec<_>>>()?;
            if !weights.is_empty() && weights.len() != keys.len() {
                return Err("one weight required per key");
            }
            let aggregate = match opts.get(1).map(Arg::option).transpose()?.as_deref() {
                None | Some("sum") => Aggregate::Sum,
                Some("min") => Aggregate::Min,
                Some("max") => Aggregate::Max,
                _ => return Err(INVALID),
            };
            if op == "zunionstore" {
                s.zunionstore(db, k, &keys, &weights, aggregate)?;
            } else {
                s.zinterstore(db, k, &keys, &weights, aggregate)?;
            }
        }
        ("zdiffstore", [keys]) => s.zdiffstore(db, k, &keys.strings()?)?,
        ("zrangestore", [source, a, b, opts @ ..]) if opts.len() <= 1 => {
            let mut options = opts
                .first()
                .map(Arg::array)
                .transpose()?
                .unwrap_or_default()
                .iter();
            let (mut byscore, mut bylex, mut rev, mut limit) = (false, false, false, None);
            while let Some(opt) = options.next() {
                match opt.option()?.as_str() {
                    "byscore" if !bylex => byscore = true,
                    "bylex" if !byscore => bylex = true,
                    "rev" => rev = true,
                    "limit" => {
                        let mut next = || {
                            let arg = options.next().ok_or(INVALID)?;
                            arg.int()
                                .or_else(|_| arg.text()?.parse::<i64>().map_err(|_| INVALID))
                        };
                        limit = Some((next()?, next()?));
                    }
                    _ => return Err(INVALID),
                }
            }
            let text = |v: &Arg| -> Result<String> {
                Ok(match v {
                    Arg::Int(n) => n.to_string(),
                    Arg::Float(n) if !n.is_nan() => n.to_string(),
                    _ => match v.text()? {
                        "pos_inf" => "+inf".into(),
                        "neg_inf" => "-inf".into(),
                        t => t.into(),
                    },
                })
            };
            s.zrangestore(
                db,
                k,
                source.bytes()?,
                &text(a)?,
                &text(b)?,
                byscore,
                bylex,
                rev,
                limit,
            )?;
        }
        _ => return Err(INVALID),
    }
    Ok(Reply::Count(s.zcard(db, k)?))
}

fn check_increment(s: &StorageInner, db: u64, k: &[u8], m: &[u8], n: Score) -> Result<f64> {
    let new = s.zscore(db, k, m)?.unwrap_or_default() + n;
    if new.is_nan() {
        return Err("resulting score is NaN");
    }
    Ok(new.0)
}

pub(crate) fn bitfield_writes(ops: &Arg) -> Result<Vec<BitfieldWrite>> {
    let mut writes = Vec::new();
    for entry in ops.items()? {
        let [increment, signed, width, offset, operand, overflow] = entry.array()? else {
            return Err(INVALID);
        };
        let width = width.unsigned::<u8>()?;
        let offset = offset.unsigned::<usize>()?;
        if offset.saturating_add(width as usize) > 1usize << 32 {
            return Err("bit offset out of range");
        }
        writes.push(BitfieldWrite {
            increment: increment.boolean()?,
            signed: signed.boolean()?,
            width,
            offset,
            operand: operand.int()?,
            overflow: overflow.text()?.to_ascii_uppercase(),
        });
    }
    Ok(writes)
}
