use super::*;
use crate::{
    mutations::{self, Arg, Reply},
    storage::strings,
};
use collections::Read;
use Command::*;

type Result<T> = std::result::Result<T, &'static str>;
const INVALID: &str = "invalid write command or arguments";

fn option(env: Env, arg: &Arg) -> Result<Atom> {
    Atom::try_from_bytes(env, arg.text()?.to_ascii_lowercase().as_bytes())
        .ok()
        .flatten()
        .ok_or(INVALID)
}

fn text(arg: &Arg) -> Result<String> {
    Ok(match arg {
        Arg::Int(n) => n.to_string(),
        Arg::Float(n) => n.to_string(),
        _ => match arg.text()? {
            "pos_inf" | "infinity" => "+inf".to_owned(),
            "neg_inf" | "neg_infinity" => "-inf".to_owned(),
            value => value.to_owned(),
        },
    })
}

fn bound<'a>(env: Env<'a>, arg: &Arg, score: bool) -> Result<Term<'a>> {
    if arg.text() == Ok("unbounded") {
        return Ok(option(env, arg)?.encode(env));
    }
    let value = |arg: &Arg| -> Result<_> {
        Ok(if score {
            crate::read_commands::encode_score(env, arg.score()?)
        } else {
            binary(env, arg.bytes()?).encode(env)
        })
    };
    if let Arg::Array(items) = arg {
        let [kind, v] = items.as_slice() else {
            return Err(INVALID);
        };
        Ok((option(env, kind)?, value(v)?).encode(env))
    } else {
        value(arg)
    }
}

fn command<'a>(env: Env<'a>, db: u64, op: &str, args: &[Arg]) -> Result<Command<'a>> {
    let b = |a: &Arg| Ok(binary(env, a.bytes()?));
    let list = |a: &Arg| a.items()?.iter().map(b).collect::<Result<Vec<_>>>();
    let atom = |a: &Arg| option(env, a);
    Ok(match (op, args) {
        ("set", [k, v]) => Set(b(k)?, b(v)?),
        ("del" | "unlink", [keys]) => Del(if matches!(keys, Arg::Bin(_)) {
            vec![b(keys)?]
        } else {
            list(keys)?
        }),
        ("flushall", []) => ClearAll(0),
        ("flushdb", []) => ClearDb(db),
        ("swapdb", [other]) => Exchange(db, other.unsigned()?),
        ("swapdb", [a, b]) => Exchange(a.unsigned()?, b.unsigned()?),
        ("copy", [k, d, opts @ ..]) if opts.len() <= 2 => Copy(
            b(k)?,
            b(d)?,
            opts.first().map(Arg::boolean).transpose()?.unwrap_or(false),
            opts.get(1).map(Arg::unsigned).transpose()?.unwrap_or(db),
        ),
        ("move" | "move_key", [k, d, opts @ ..]) if opts.len() <= 1 => Move(
            b(k)?,
            d.unsigned()?,
            opts.first().map(Arg::boolean).transpose()?.unwrap_or(false),
        ),
        ("rename", [k, d]) => Rename(b(k)?, b(d)?),
        ("renamenx", [k, d]) => Renamenx(b(k)?, b(d)?),
        ("hset", [k, f, v]) => Hset(b(k)?, b(f)?, b(v)?),
        ("hset" | "hmset", [k, pairs]) => Hmset(
            b(k)?,
            pairs
                .pairs()?
                .into_iter()
                .map(|(f, v)| (binary(env, f), binary(env, v)))
                .collect(),
        ),
        ("hsetnx", [k, f, v]) => Hsetnx(b(k)?, b(f)?, b(v)?),
        ("hdel", [k, fields]) => Hdel(b(k)?, list(fields)?),
        ("hgetdel", [k, fields]) => Hgetdel(b(k)?, list(fields)?),
        ("sadd", [k, v]) => Sadd(b(k)?, list(v)?),
        ("srem", [k, v]) => Srem(b(k)?, list(v)?),
        ("smove", [k, d, v]) => Smove(b(k)?, b(d)?, b(v)?),
        ("sunionstore", [k, v]) => Sunionstore(b(k)?, list(v)?),
        ("sinterstore", [k, v]) => Sinterstore(b(k)?, list(v)?),
        ("sdiffstore", [k, v]) => Sdiffstore(b(k)?, list(v)?),
        ("lpush", [k, v]) => Lpush(b(k)?, list(v)?),
        ("lpushx", [k, v]) => Lpushx(b(k)?, list(v)?),
        ("rpush", [k, v]) => Rpush(b(k)?, list(v)?),
        ("rpushx", [k, v]) => Rpushx(b(k)?, list(v)?),
        ("lpop", [k]) => Lpop(b(k)?),
        ("rpop", [k]) => Rpop(b(k)?),
        ("lpop" | "lpop_count", [k, n]) => LpopCount(b(k)?, n.unsigned()?),
        ("rpop" | "rpop_count", [k, n]) => RpopCount(b(k)?, n.unsigned()?),
        ("lset", [k, i, v]) => Lset(b(k)?, i.int()?, b(v)?),
        ("ltrim", [k, i, j]) => Ltrim(b(k)?, i.int()?, j.int()?),
        ("lrem", [k, n, v]) => Lrem(b(k)?, n.int()?, b(v)?),
        ("linsert", [k, side, pivot, v]) => Linsert(b(k)?, atom(side)?, b(pivot)?, b(v)?),
        ("lmove", [k, d, x, y]) => Lmove(b(k)?, b(d)?, atom(x)?, atom(y)?),
        ("rpoplpush", [k, d]) => Rpoplpush(b(k)?, b(d)?),
        ("zadd", [k, pairs, opts @ ..]) if opts.len() <= 1 => {
            let rows = pairs
                .items()?
                .iter()
                .map(|item| {
                    let [s, m] = item.array()? else {
                        return Err(INVALID);
                    };
                    Ok((s.score()?, b(m)?))
                })
                .collect::<Result<_>>()?;
            let opts = opts
                .first()
                .map(Arg::array)
                .transpose()?
                .unwrap_or_default();
            Zadd(
                b(k)?,
                rows,
                opts.iter()
                    .map(|o| Ok(atom(o)?.encode(env)))
                    .collect::<Result<_>>()?,
            )
        }
        ("zrem", [k, v]) => Zrem(b(k)?, list(v)?),
        ("zincrby", [k, n, m]) => Zincrby(b(k)?, n.score()?, b(m)?),
        ("zpopmin" | "zpopmax", [k, opts @ ..]) if opts.len() <= 1 => {
            let n = opts.first().map(Arg::unsigned).transpose()?.unwrap_or(1);
            if op == "zpopmin" {
                Zpopmin(b(k)?, n)
            } else {
                Zpopmax(b(k)?, n)
            }
        }
        ("zremrangebyrank", [k, x, y]) => Zremrangebyrank(b(k)?, x.int()?, y.int()?),
        ("zremrangebyscore", [k, x, y]) => {
            Zremrangebyscore(b(k)?, bound(env, x, true)?, bound(env, y, true)?)
        }
        ("zremrangebylex", [k, x, y]) => {
            Zremrangebylex(b(k)?, bound(env, x, false)?, bound(env, y, false)?)
        }
        ("zdiffstore", [k, v]) => Zdiffstore(b(k)?, list(v)?),
        ("zunionstore" | "zinterstore", [k, v, opts @ ..]) if opts.len() <= 2 => {
            rustler::atoms! {sum}
            let weights = opts
                .first()
                .map(Arg::array)
                .transpose()?
                .unwrap_or_default()
                .iter()
                .map(Arg::score)
                .collect::<Result<_>>()?;
            let agg = opts.get(1).map(atom).transpose()?.unwrap_or_else(sum);
            if op == "zunionstore" {
                Zunionstore(b(k)?, list(v)?, weights, agg)
            } else {
                Zinterstore(b(k)?, list(v)?, weights, agg)
            }
        }
        ("zrangestore", [k, src, x, y, opts @ ..]) if opts.len() <= 1 => {
            let opts = opts
                .first()
                .map(Arg::array)
                .transpose()?
                .unwrap_or_default()
                .iter()
                .map(text)
                .collect::<Result<_>>()?;
            Zrangestore(b(k)?, b(src)?, text(x)?, text(y)?, opts)
        }
        _ => return Err(INVALID),
    })
}

fn string(batch: &Batch, db: u32, key: &[u8]) -> NifResult<Option<Vec<u8>>> {
    let Some(mut raw) = batch.writes.get(root(db, key)).map_err(io_error)? else {
        return Ok(None);
    };
    if raw.first() != Some(&0) {
        return Err(failure(wrongtype()));
    }
    raw.remove(0);
    Ok(Some(raw))
}

fn invalid(msg: &'static str) -> Error {
    Error::Term(Box::new(msg))
}

pub(super) fn execute<'a>(
    env: Env<'a>,
    batch: &mut Batch,
    number: u64,
    name: &str,
    args: &[Arg],
    replies: bool,
) -> NifResult<Term<'a>> {
    let bytes = |a: &Arg| a.bytes().map_err(invalid).map(|v| binary(env, v));
    batch.last_hash = None;
    let db = batch.resolve(number)?;
    let exists = |key: &[u8]| {
        batch
            .kind(&root(db, key))
            .map(|(kind, _)| kind != Kind::Missing)
    };
    let response = match (name, args) {
        ("setnx", [k, v]) => {
            let (k, v) = (bytes(k)?, bytes(v)?);
            if exists(&k)? {
                return Ok(false.encode(env));
            }
            batch.replace(db, &k, Some(&v))?;
            Reply::Bool(true)
        }
        ("mset" | "msetex" | "msetnx", [pairs]) => {
            let pairs = pairs.pairs().map_err(invalid)?;
            if name == "msetnx" {
                for (k, _) in &pairs {
                    if exists(k)? {
                        return Ok(false.encode(env));
                    }
                }
            }
            for (k, v) in pairs {
                batch.replace(db, k, Some(v))?;
            }
            Reply::Bool(true)
        }
        ("hsetex", [k, mode, pairs]) => {
            let k = bytes(k)?;
            let mode = mode.text().map_err(invalid)?.to_ascii_lowercase();
            if !matches!(mode.as_str(), "nil" | "nx" | "xx") {
                return Err(Error::BadArg);
            }
            let pairs = pairs.pairs().map_err(invalid)?;
            let mut rows = Vec::with_capacity(pairs.len());
            for (f, v) in pairs {
                let f = binary(env, f);
                let present =
                    collections::read(env, &batch.writes.snapshot(), db, Read::Hexists(k, f))?
                        .decode::<bool>()?;
                if (mode == "nx" && present) || (mode == "xx" && !present) {
                    return Ok(false.encode(env));
                }
                rows.push((f, binary(env, v)));
            }
            batch.stage(env, db, Hmset(k, rows), false)?;
            Reply::Bool(true)
        }
        ("hincrby" | "hincrbyfloat", [k, f, n]) => {
            let (k, f) = (bytes(k)?, bytes(f)?);
            let old = collections::read(env, &batch.writes.snapshot(), db, Read::Hget(k, f))?
                .decode::<Option<Binary>>()?;
            let text = old
                .as_ref()
                .map(|b| std::str::from_utf8(b))
                .transpose()
                .map_err(|_| Error::BadArg)?
                .unwrap_or("0");
            let (result, value) = if name == "hincrby" {
                let value = text
                    .parse::<i64>()
                    .ok()
                    .and_then(|v| v.checked_add(n.int().ok()?))
                    .ok_or_else(|| invalid("ERR hash value is not an integer or out of range"))?;
                (Reply::Int(value), value.to_string())
            } else {
                let value = text
                    .parse::<f64>()
                    .map_err(|_| invalid("ERR hash value is not a float"))?
                    + n.score().map_err(invalid)?;
                if !value.is_finite() {
                    return Err(invalid("increment would produce NaN or infinity"));
                }
                (Reply::Score(value), value.to_string())
            };
            batch.stage(env, db, Hset(k, f, binary(env, value.as_bytes())), false)?;
            result
        }
        ("bitop", [op, d, keys]) => {
            let sources = keys
                .strings()
                .map_err(invalid)?
                .into_iter()
                .map(|k| string(batch, db, k))
                .collect::<NifResult<Vec<_>>>()?;
            let refs = sources.iter().map(Option::as_ref).collect::<Vec<_>>();
            let value =
                strings::combine_bits(&op.text().map_err(invalid)?.to_ascii_uppercase(), &refs)
                    .map_err(invalid)?;
            batch.replace(
                db,
                d.bytes().map_err(invalid)?,
                (!value.is_empty()).then_some(&value),
            )?;
            Reply::Count(value.len())
        }
        ("getset", [k, v]) => {
            let k = k.bytes().map_err(invalid)?;
            let old = string(batch, db, k)?;
            batch.replace(db, k, Some(v.bytes().map_err(invalid)?))?;
            return Ok(old.map(|v| binary(env, &v)).encode(env));
        }
        ("getdel", [k]) => {
            let k = k.bytes().map_err(invalid)?;
            let old = string(batch, db, k)?;
            batch.replace(db, k, None)?;
            return Ok(old.map(|v| binary(env, &v)).encode(env));
        }
        (
            "incr" | "decr" | "incrby" | "decrby" | "append" | "setrange" | "setbit" | "bitfield",
            [k, rest @ ..],
        ) => {
            let key = k.bytes().map_err(invalid)?;
            let old = string(batch, db, key)?;
            let missing = old.is_none();
            let mut value = old.unwrap_or_default();
            let result = match (name, rest) {
                ("append", [v]) => {
                    value.extend_from_slice(v.bytes().map_err(invalid)?);
                    Reply::Count(value.len())
                }
                ("setrange", [offset, v]) => {
                    let start = offset.unsigned::<usize>().map_err(invalid)?;
                    let v = v.bytes().map_err(invalid)?;
                    if v.is_empty() {
                        return Ok(value.len().encode(env));
                    }
                    let end = start.saturating_add(v.len());
                    if end > 512 * 1024 * 1024 {
                        return Err(invalid("offset out of range"));
                    }
                    value.resize(value.len().max(end), 0);
                    value[start..end].copy_from_slice(v);
                    Reply::Count(value.len())
                }
                ("setbit", [offset, bit]) => {
                    let offset = offset.unsigned::<u32>().map_err(invalid)?;
                    let bit = bit.unsigned::<u8>().map_err(invalid)?;
                    if bit > 1 {
                        return Err(invalid("bit must be 0 or 1"));
                    }
                    let i = (offset / 8) as usize;
                    value.resize(value.len().max(i + 1), 0);
                    let shift = 7 - offset % 8;
                    let old = (value[i] >> shift) & 1;
                    value[i] = (value[i] & !(1 << shift)) | (bit << shift);
                    Reply::Int(old.into())
                }
                ("bitfield", [ops]) => {
                    let writes = mutations::bitfield_writes(ops).map_err(invalid)?;
                    let mut results = Vec::with_capacity(writes.len());
                    strings::update_bits(&mut value, writes, |r| results.push(r))
                        .map_err(invalid)?;
                    Reply::Fields(results)
                }
                ("incr" | "decr", []) | ("incrby" | "decrby", [_]) => {
                    let delta = rest
                        .first()
                        .map(Arg::int)
                        .transpose()
                        .map_err(invalid)?
                        .unwrap_or(1);
                    let delta = if name.starts_with("decr") {
                        delta
                            .checked_neg()
                            .ok_or_else(|| invalid("decrement would overflow"))?
                    } else {
                        delta
                    };
                    let n = if missing {
                        0
                    } else {
                        std::str::from_utf8(&value)
                            .ok()
                            .and_then(|s| s.parse::<i64>().ok())
                            .ok_or_else(|| invalid("value is not an integer or out of range"))?
                    };
                    let n = n
                        .checked_add(delta)
                        .ok_or_else(|| invalid("increment would overflow"))?;
                    value = n.to_string().into_bytes();
                    Reply::Int(n)
                }
                _ => return Err(Error::BadArg),
            };
            batch.replace(db, key, Some(&value))?;
            result
        }
        _ => {
            return apply(
                env,
                batch,
                number,
                command(env, number, name, args).map_err(|_| Error::BadArg)?,
                &mut None,
                replies,
            )
        }
    };
    Ok(response.term(env))
}
