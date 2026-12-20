use crate::atoms;
use crate::storage::{Bytes, ReadDb, StorageInner};
use ordered_float::OrderedFloat;
use rustler::types::tuple;
use rustler::{Atom, Binary, Encoder, Env, NewBinary, ResourceArc, Term};
use smallvec::SmallVec;
use std::sync::Arc;

type ReadResult<'a> = Result<rustler::Term<'a>, &'static str>;
const WRONG_TYPE: &str = "WRONGTYPE: Operation against a key holding the wrong kind of value";

pub(crate) enum LargeBinary {
    String(Arc<Vec<u8>>),
    Field(Bytes),
}

#[rustler::resource_impl(register = false)]
impl rustler::Resource for LargeBinary {}

fn binary<'a>(env: Env<'a>, bytes: &[u8], retain: impl FnOnce() -> LargeBinary) -> Term<'a> {
    // Pin only this value. String writes use Arc::make_mut and hash fields are immutable.
    if bytes.len() >= 8192 {
        return ResourceArc::new(retain())
            .make_binary(env, |value| match value {
                LargeBinary::String(v) => v.as_slice(),
                LargeBinary::Field(v) => v.as_slice(),
            })
            .encode(env);
    }
    let mut value = NewBinary::new(env, bytes.len());
    value.as_mut_slice().copy_from_slice(bytes);
    value.into()
}

pub(crate) fn field_binary<'a>(env: Env<'a>, v: &Bytes) -> Term<'a> {
    binary(env, v.as_slice(), || LargeBinary::Field(v.clone()))
}

pub(crate) type Results<'a> = SmallVec<[Term<'a>; 16]>;

pub(crate) fn list<'a>(env: Env<'a>, values: &Results<'a>) -> Term<'a> {
    values
        .iter()
        .rev()
        .fold(Term::list_new_empty(env), |tail, item| {
            tail.list_prepend(*item)
        })
}

macro_rules! direct_read {
    (database, $name:ident, $handler:ident, $($arg:ident),+) => {
        direct_read!(@nif $name, $handler, |inner, db| (inner.read_db(db)), $($arg),+);
    };
    ($name:ident, $handler:ident, $($arg:ident),+) => {
        direct_read!(@nif $name, $handler, |inner, db| (inner, db), $($arg),+);
    };
    (@nif $name:ident, $handler:ident, |$inner:ident, $db:ident| ($($ctx:expr),+), $($arg:ident),+) => {
        #[rustler::nif]
        fn $name<'a>(env: Env<'a>, source: crate::handle::Source, $db: u64, $($arg: Term<'a>),+) -> Term<'a> {
            source.read(env, $db, false, |$inner| {
                $handler(env, $($ctx),+, &[$($arg),+])
                    .unwrap_or_else(|reason| encode_error(env, reason))
            })
        }
    };
}

direct_read!(database, try_get, handle_get, key);
direct_read!(try_first, handle_first, count);
direct_read!(try_last, handle_last, count);
direct_read!(try_next, handle_next, key, count);
direct_read!(try_prev, handle_prev, key, count);

direct_read!(try_llen, handle_llen, key);
direct_read!(try_lrange, handle_lrange, key, start, stop);

direct_read!(try_smembers, handle_smembers, key);
direct_read!(try_scard, handle_scard, key);
direct_read!(try_sismember, handle_sismember, key, member);
direct_read!(try_smismember, handle_smismember, key, members);
direct_read!(try_srandmember, handle_srandmember, key, count);
direct_read!(try_sunion, handle_sunion, keys);
direct_read!(try_sinter, handle_sinter, keys);
direct_read!(try_sdiff, handle_sdiff, keys);
direct_read!(try_sintercard, handle_sintercard, keys);
direct_read!(try_sfirst, handle_sfirst, key, count);
direct_read!(try_slast, handle_slast, key, count);
direct_read!(try_snext, handle_snext, key, member, count);
direct_read!(try_sprev, handle_sprev, key, member, count);

direct_read!(database, try_hget, handle_hget, key, field);
direct_read!(database, try_hmget, handle_hmget, key, fields);
direct_read!(database, try_hgetall, handle_hgetall, key);
direct_read!(database, try_hkeys, handle_hkeys, key);
direct_read!(database, try_hvals, handle_hvals, key);
direct_read!(database, try_hlen, handle_hlen, key);
direct_read!(database, try_hexists, handle_hexists, key, field);
direct_read!(try_hstrlen, handle_hstrlen, key, field);
direct_read!(try_hrandfield, handle_hrandfield, key, count, with_values);
direct_read!(try_hfirst, handle_hfirst, key, count);
direct_read!(try_hlast, handle_hlast, key, count);
direct_read!(try_hnext, handle_hnext, key, field, count);
direct_read!(try_hprev, handle_hprev, key, field, count);

direct_read!(try_zrange, handle_zrange, key, start, stop, with_scores);
direct_read!(try_zcard, handle_zcard, key);
direct_read!(try_zscore, handle_zscore, key, member);
direct_read!(
    try_zrangebyscore,
    handle_zrangebyscore,
    key,
    min,
    max,
    with_scores
);
direct_read!(try_zrank, handle_zrank, key, member);
direct_read!(try_zrevrank, handle_zrevrank, key, member);
direct_read!(try_zfirst, handle_zfirst, key, count);
direct_read!(try_zlast, handle_zlast, key, count);
direct_read!(try_znext, handle_znext, key, member, count);
direct_read!(try_zprev, handle_zprev, key, member, count);

/// Encodes a float for Elixir. BEAM floats cannot be infinite or NaN, so those
/// use the atoms that write commands accept: `:pos_inf`, `:neg_inf`, `:nan`.
pub(crate) fn encode_score<'a>(env: rustler::Env<'a>, score: f64) -> rustler::Term<'a> {
    if score == f64::INFINITY {
        atoms::pos_inf().encode(env)
    } else if score == f64::NEG_INFINITY {
        atoms::neg_inf().encode(env)
    } else if score.is_nan() {
        atoms::nan().encode(env)
    } else {
        score.encode(env)
    }
}

/// Decodes a score range bound: a float, `:pos_inf` or `:neg_inf`.
fn decode_range_score(term: rustler::Term) -> Result<f64, rustler::Error> {
    if let Ok(atom) = term.decode::<rustler::Atom>() {
        if atom == atoms::pos_inf() {
            return Ok(f64::INFINITY);
        } else if atom == atoms::neg_inf() {
            return Ok(f64::NEG_INFINITY);
        }
        return Err(rustler::Error::BadArg);
    }
    term.decode::<f64>()
}

pub fn execute<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    database: ReadDb<'_>,
    cmd_term: rustler::Term<'a>,
) -> rustler::Term<'a> {
    // Rustler decodes fixed-size tuples without allocating a Vec.
    if let Ok((op, key)) = cmd_term.decode::<(Atom, Term)>() {
        return dispatch_read_command(env, inner, db, database, op, &[key])
            .unwrap_or_else(|reason| encode_error(env, reason));
    }
    if let Ok((op, key, arg)) = cmd_term.decode::<(Atom, Term, Term)>() {
        return dispatch_read_command(env, inner, db, database, op, &[key, arg])
            .unwrap_or_else(|reason| encode_error(env, reason));
    }
    // Decode the command tuple: {command_atom, arg1, arg2, ...}
    let cmd_terms: Result<Vec<rustler::Term>, _> = tuple::get_tuple(cmd_term);

    let Ok(cmd_terms) = cmd_terms else {
        return encode_error(env, "Invalid command tuple");
    };

    if cmd_terms.is_empty() {
        return encode_error(env, "Empty command tuple");
    }

    // First element is command atom
    let Ok(cmd_atom) = cmd_terms[0].decode::<rustler::Atom>() else {
        return encode_error(env, "Invalid command atom");
    };

    // Rest are arguments
    let args = &cmd_terms[1..];

    // Dispatch to handler
    let result = dispatch_read_command(env, inner, db, database, cmd_atom, args);

    match result {
        Ok(term) => term,
        Err(error_msg) => encode_error(env, error_msg),
    }
}

fn encode_error<'a>(env: rustler::Env<'a>, error: &str) -> rustler::Term<'a> {
    (atoms::error(), error).encode(env)
}

fn dispatch_read_command<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    database: ReadDb<'_>,
    cmd_atom: rustler::Atom,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    // String commands
    if cmd_atom == atoms::get() {
        handle_get(env, database, args)
    } else if cmd_atom == atoms::hget() {
        handle_hget(env, database, args)
    } else if cmd_atom == atoms::hmget() {
        handle_hmget(env, database, args)
    // Key commands
    } else if cmd_atom == atoms::first() {
        handle_first(env, inner, db, args)
    } else if cmd_atom == atoms::last() {
        handle_last(env, inner, db, args)
    } else if cmd_atom == atoms::next() {
        handle_next(env, inner, db, args)
    } else if cmd_atom == atoms::prev() {
        handle_prev(env, inner, db, args)
    // Set commands
    } else if cmd_atom == atoms::smembers() {
        handle_smembers(env, inner, db, args)
    } else if cmd_atom == atoms::sismember() {
        handle_sismember(env, inner, db, args)
    } else if cmd_atom == atoms::scard() {
        handle_scard(env, inner, db, args)
    } else if cmd_atom == atoms::sfirst() {
        handle_sfirst(env, inner, db, args)
    } else if cmd_atom == atoms::slast() {
        handle_slast(env, inner, db, args)
    } else if cmd_atom == atoms::snext() {
        handle_snext(env, inner, db, args)
    } else if cmd_atom == atoms::sprev() {
        handle_sprev(env, inner, db, args)
    } else if cmd_atom == atoms::smismember() {
        handle_smismember(env, inner, db, args)
    } else if cmd_atom == atoms::srandmember() {
        handle_srandmember(env, inner, db, args)
    } else if cmd_atom == atoms::sunion() {
        handle_sunion(env, inner, db, args)
    } else if cmd_atom == atoms::sinter() {
        handle_sinter(env, inner, db, args)
    } else if cmd_atom == atoms::sdiff() {
        handle_sdiff(env, inner, db, args)
    } else if cmd_atom == atoms::sintercard() {
        handle_sintercard(env, inner, db, args)
    // List commands
    } else if cmd_atom == atoms::llen() {
        handle_llen(env, inner, db, args)
    } else if cmd_atom == atoms::lrange() {
        handle_lrange(env, inner, db, args)
    // Hash commands
    } else if cmd_atom == atoms::hgetall() {
        handle_hgetall(env, database, args)
    } else if cmd_atom == atoms::hkeys() {
        handle_hkeys(env, database, args)
    } else if cmd_atom == atoms::hvals() {
        handle_hvals(env, database, args)
    } else if cmd_atom == atoms::hlen() {
        handle_hlen(env, database, args)
    } else if cmd_atom == atoms::hexists() {
        handle_hexists(env, database, args)
    } else if cmd_atom == atoms::hfirst() {
        handle_hfirst(env, inner, db, args)
    } else if cmd_atom == atoms::hlast() {
        handle_hlast(env, inner, db, args)
    } else if cmd_atom == atoms::hnext() {
        handle_hnext(env, inner, db, args)
    } else if cmd_atom == atoms::hprev() {
        handle_hprev(env, inner, db, args)
    } else if cmd_atom == atoms::hstrlen() {
        handle_hstrlen(env, inner, db, args)
    } else if cmd_atom == atoms::hrandfield() {
        handle_hrandfield(env, inner, db, args)
    // Sorted set commands
    } else if cmd_atom == atoms::zscore() {
        handle_zscore(env, inner, db, args)
    } else if cmd_atom == atoms::zcard() {
        handle_zcard(env, inner, db, args)
    } else if cmd_atom == atoms::zrange() {
        handle_zrange(env, inner, db, args)
    } else if cmd_atom == atoms::zrangebyscore() {
        handle_zrangebyscore(env, inner, db, args)
    } else if cmd_atom == atoms::zrank() {
        handle_zrank(env, inner, db, args)
    } else if cmd_atom == atoms::zrevrank() {
        handle_zrevrank(env, inner, db, args)
    } else if cmd_atom == atoms::zcount() {
        handle_zcount(env, inner, db, args)
    } else if cmd_atom == atoms::zfirst() {
        handle_zfirst(env, inner, db, args)
    } else if cmd_atom == atoms::zlast() {
        handle_zlast(env, inner, db, args)
    } else if cmd_atom == atoms::znext() {
        handle_znext(env, inner, db, args)
    } else if cmd_atom == atoms::zprev() {
        handle_zprev(env, inner, db, args)
    } else {
        Err("Unknown read command")
    }
}

// String commands
fn handle_get<'a>(
    env: rustler::Env<'a>,
    database: ReadDb<'_>,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 1 {
        return Err("GET requires exactly 1 argument: key");
    }

    let Ok(key) = args[0].decode::<rustler::Binary>() else {
        return Err("GET key must be a binary");
    };

    let value = database.get(key.as_slice()).map_err(|_| WRONG_TYPE)?;
    Ok((
        atoms::ok(),
        value.map(|v| binary(env, v, || LargeBinary::String(v.clone()))),
    )
        .encode(env))
}

// Key commands
pub(crate) fn lex_range(opts: Option<&Term>) -> Result<crate::storage::LexRange, &'static str> {
    use crate::storage::LexRange;
    use crate::write_commands::decode_lex_bound;
    let Some(opts) = opts else {
        return Ok(LexRange::default());
    };
    let options = opts
        .decode::<Vec<(Atom, Term)>>()
        .map_err(|_| "expected range options")?;
    let mut range = LexRange::default();
    for &(key, value) in &options {
        if key == atoms::prefix() && options.len() == 1 {
            return Ok(LexRange::prefix(
                value
                    .decode::<Binary>()
                    .map_err(|_| "expected binary prefix")?
                    .as_slice(),
            ));
        } else if key == atoms::min() {
            range.min = decode_lex_bound(value).map_err(|_| "invalid min bound")?;
        } else if key == atoms::max() {
            range.max = decode_lex_bound(value).map_err(|_| "invalid max bound")?;
        } else {
            return Err("expected prefix or min/max bounds");
        }
    }
    Ok(range)
}

fn handle_first<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 1 && args.len() != 2 {
        return Err("FIRST requires 1 argument: count and optional range");
    }

    let Ok(count) = args[0].decode::<u64>() else {
        return Err("FIRST count must be a non-negative integer");
    };

    let count = usize::try_from(count).map_err(|_| "FIRST count is too large")?;
    let keys = inner.key_page(db, count, &lex_range(args.get(1))?, None, false);
    let binaries: Vec<rustler::Binary> = keys
        .iter()
        .map(|k| {
            let mut binary = rustler::types::OwnedBinary::new(k.len()).unwrap();
            binary.as_mut_slice().copy_from_slice(k.as_slice());
            binary.release(env)
        })
        .collect();
    Ok((atoms::ok(), binaries).encode(env))
}

fn handle_last<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 1 && args.len() != 2 {
        return Err("LAST requires 1 argument: count and optional range");
    }

    let Ok(count) = args[0].decode::<u64>() else {
        return Err("LAST count must be a non-negative integer");
    };

    let count = usize::try_from(count).map_err(|_| "LAST count is too large")?;
    let keys = inner.key_page(db, count, &lex_range(args.get(1))?, None, true);
    let binaries: Vec<rustler::Binary> = keys
        .iter()
        .map(|k| {
            let mut binary = rustler::types::OwnedBinary::new(k.len()).unwrap();
            binary.as_mut_slice().copy_from_slice(k.as_slice());
            binary.release(env)
        })
        .collect();
    Ok((atoms::ok(), binaries).encode(env))
}

fn handle_next<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 2 && args.len() != 3 {
        return Err("NEXT requires 2 arguments: key, count and optional range");
    }

    let (Ok(key), Ok(count)) = (args[0].decode::<rustler::Binary>(), args[1].decode::<u64>())
    else {
        return Err("NEXT key must be a binary, count must be a non-negative integer");
    };

    let count = usize::try_from(count).map_err(|_| "NEXT count is too large")?;
    let keys = inner.key_page(
        db,
        count,
        &lex_range(args.get(2))?,
        Some(key.as_slice()),
        false,
    );
    let binaries: Vec<rustler::Binary> = keys
        .iter()
        .map(|k| {
            let mut binary = rustler::types::OwnedBinary::new(k.len()).unwrap();
            binary.as_mut_slice().copy_from_slice(k.as_slice());
            binary.release(env)
        })
        .collect();
    Ok((atoms::ok(), binaries).encode(env))
}

fn handle_prev<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 2 && args.len() != 3 {
        return Err("PREV requires 2 arguments: key, count and optional range");
    }

    let (Ok(key), Ok(count)) = (args[0].decode::<rustler::Binary>(), args[1].decode::<u64>())
    else {
        return Err("PREV key must be a binary, count must be a non-negative integer");
    };

    let count = usize::try_from(count).map_err(|_| "PREV count is too large")?;
    let keys = inner.key_page(
        db,
        count,
        &lex_range(args.get(2))?,
        Some(key.as_slice()),
        true,
    );
    let binaries: Vec<rustler::Binary> = keys
        .iter()
        .map(|k| {
            let mut binary = rustler::types::OwnedBinary::new(k.len()).unwrap();
            binary.as_mut_slice().copy_from_slice(k.as_slice());
            binary.release(env)
        })
        .collect();
    Ok((atoms::ok(), binaries).encode(env))
}

// Set commands
fn handle_smembers<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 1 {
        return Err("SMEMBERS requires exactly 1 argument: key");
    }

    let Ok(key) = args[0].decode::<rustler::Binary>() else {
        return Err("SMEMBERS key must be a binary");
    };

    match inner.smembers(db, key.as_slice()) {
        Ok(members) => {
            let binaries: Vec<rustler::Binary> = members
                .iter()
                .map(|m| {
                    let mut binary = rustler::types::OwnedBinary::new(m.len()).unwrap();
                    binary.as_mut_slice().copy_from_slice(m.as_slice());
                    binary.release(env)
                })
                .collect();
            Ok((atoms::ok(), binaries).encode(env))
        }
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_sismember<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 2 {
        return Err("SISMEMBER requires exactly 2 arguments: key, member");
    }

    let (Ok(key), Ok(member)) = (
        args[0].decode::<rustler::Binary>(),
        args[1].decode::<rustler::Binary>(),
    ) else {
        return Err("SISMEMBER key and member must be binaries");
    };

    match inner.sismember(db, key.as_slice(), member.as_slice()) {
        Ok(is_member) => Ok((atoms::ok(), is_member).encode(env)),
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_scard<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 1 {
        return Err("SCARD requires exactly 1 argument: key");
    }

    let Ok(key) = args[0].decode::<rustler::Binary>() else {
        return Err("SCARD key must be a binary");
    };

    match inner.scard(db, key.as_slice()) {
        Ok(count) => Ok((atoms::ok(), count).encode(env)),
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_sfirst<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 2 && args.len() != 3 {
        return Err("SFIRST requires 2 arguments: key, count and optional range");
    }

    let (Ok(key), Ok(count)) = (args[0].decode::<rustler::Binary>(), args[1].decode::<u64>())
    else {
        return Err("SFIRST key must be a binary, count must be a non-negative integer");
    };

    let count = usize::try_from(count).map_err(|_| "SFIRST count is too large")?;
    match inner.set_page(
        db,
        key.as_slice(),
        count,
        &lex_range(args.get(2))?,
        None,
        false,
    ) {
        Ok(members) => {
            let binaries: Vec<rustler::Binary> = members
                .iter()
                .map(|m| {
                    let mut binary = rustler::types::OwnedBinary::new(m.len()).unwrap();
                    binary.as_mut_slice().copy_from_slice(m.as_slice());
                    binary.release(env)
                })
                .collect();
            Ok((atoms::ok(), binaries).encode(env))
        }
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_slast<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 2 && args.len() != 3 {
        return Err("SLAST requires 2 arguments: key, count and optional range");
    }

    let (Ok(key), Ok(count)) = (args[0].decode::<rustler::Binary>(), args[1].decode::<u64>())
    else {
        return Err("SLAST key must be a binary, count must be a non-negative integer");
    };

    let count = usize::try_from(count).map_err(|_| "SLAST count is too large")?;
    match inner.set_page(
        db,
        key.as_slice(),
        count,
        &lex_range(args.get(2))?,
        None,
        true,
    ) {
        Ok(members) => {
            let binaries: Vec<rustler::Binary> = members
                .iter()
                .map(|m| {
                    let mut binary = rustler::types::OwnedBinary::new(m.len()).unwrap();
                    binary.as_mut_slice().copy_from_slice(m.as_slice());
                    binary.release(env)
                })
                .collect();
            Ok((atoms::ok(), binaries).encode(env))
        }
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_snext<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 3 && args.len() != 4 {
        return Err("SNEXT requires 3 arguments: key, member, count and optional range");
    }

    let (Ok(key), Ok(member), Ok(count)) = (
        args[0].decode::<rustler::Binary>(),
        args[1].decode::<rustler::Binary>(),
        args[2].decode::<u64>(),
    ) else {
        return Err("SNEXT key and member must be binaries, count must be a non-negative integer");
    };

    let count = usize::try_from(count).map_err(|_| "SNEXT count is too large")?;
    match inner.set_page(
        db,
        key.as_slice(),
        count,
        &lex_range(args.get(3))?,
        Some(member.as_slice()),
        false,
    ) {
        Ok(members) => {
            let binaries: Vec<rustler::Binary> = members
                .iter()
                .map(|m| {
                    let mut binary = rustler::types::OwnedBinary::new(m.len()).unwrap();
                    binary.as_mut_slice().copy_from_slice(m.as_slice());
                    binary.release(env)
                })
                .collect();
            Ok((atoms::ok(), binaries).encode(env))
        }
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_sprev<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 3 && args.len() != 4 {
        return Err("SPREV requires 3 arguments: key, member, count and optional range");
    }

    let (Ok(key), Ok(member), Ok(count)) = (
        args[0].decode::<rustler::Binary>(),
        args[1].decode::<rustler::Binary>(),
        args[2].decode::<u64>(),
    ) else {
        return Err("SPREV key and member must be binaries, count must be a non-negative integer");
    };

    let count = usize::try_from(count).map_err(|_| "SPREV count is too large")?;
    match inner.set_page(
        db,
        key.as_slice(),
        count,
        &lex_range(args.get(3))?,
        Some(member.as_slice()),
        true,
    ) {
        Ok(members) => {
            let binaries: Vec<rustler::Binary> = members
                .iter()
                .map(|m| {
                    let mut binary = rustler::types::OwnedBinary::new(m.len()).unwrap();
                    binary.as_mut_slice().copy_from_slice(m.as_slice());
                    binary.release(env)
                })
                .collect();
            Ok((atoms::ok(), binaries).encode(env))
        }
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_smismember<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 2 {
        return Err("SMISMEMBER requires exactly 2 arguments: key, members");
    }

    let (Ok(key), Ok(members_list)) = (
        args[0].decode::<rustler::Binary>(),
        args[1].decode::<Vec<rustler::Binary>>(),
    ) else {
        return Err("SMISMEMBER key must be a binary and members must be a list of binaries");
    };

    let members: Vec<&[u8]> = members_list.iter().map(|b| b.as_slice()).collect();
    match inner.smismember(db, key.as_slice(), &members) {
        Ok(results) => Ok((atoms::ok(), results).encode(env)),
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_srandmember<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 2 {
        return Err("SRANDMEMBER requires exactly 2 arguments: key, count");
    }

    let (Ok(key), Ok(count)) = (args[0].decode::<rustler::Binary>(), args[1].decode::<i64>())
    else {
        return Err("SRANDMEMBER key must be a binary and count must be an integer");
    };

    match inner.srandmember(db, key.as_slice(), count) {
        Ok(members) => {
            let binaries: Vec<rustler::Binary> = members
                .iter()
                .map(|m| {
                    let mut binary = rustler::types::OwnedBinary::new(m.len()).unwrap();
                    binary.as_mut_slice().copy_from_slice(m.as_slice());
                    binary.release(env)
                })
                .collect();
            Ok((atoms::ok(), binaries).encode(env))
        }
        Err("WRONGTYPE Operation against a key holding the wrong kind of value") => {
            Err("WRONGTYPE: Operation against a key holding the wrong kind of value")
        }
        Err(reason) => Err(reason),
    }
}

fn handle_sunion<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 1 {
        return Err("SUNION requires exactly 1 argument: keys");
    }

    let Ok(keys_list) = args[0].decode::<Vec<rustler::Binary>>() else {
        return Err("SUNION keys must be a list of binaries");
    };

    let keys: Vec<&[u8]> = keys_list.iter().map(|b| b.as_slice()).collect();
    match inner.sunion(db, &keys) {
        Ok(members) => {
            let binaries: Vec<rustler::Binary> = members
                .iter()
                .map(|m| {
                    let mut binary = rustler::types::OwnedBinary::new(m.len()).unwrap();
                    binary.as_mut_slice().copy_from_slice(m.as_slice());
                    binary.release(env)
                })
                .collect();
            Ok((atoms::ok(), binaries).encode(env))
        }
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_sinter<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 1 {
        return Err("SINTER requires exactly 1 argument: keys");
    }

    let Ok(keys_list) = args[0].decode::<Vec<rustler::Binary>>() else {
        return Err("SINTER keys must be a list of binaries");
    };

    let keys: Vec<&[u8]> = keys_list.iter().map(|b| b.as_slice()).collect();
    match inner.sinter(db, &keys) {
        Ok(members) => {
            let binaries: Vec<rustler::Binary> = members
                .iter()
                .map(|m| {
                    let mut binary = rustler::types::OwnedBinary::new(m.len()).unwrap();
                    binary.as_mut_slice().copy_from_slice(m.as_slice());
                    binary.release(env)
                })
                .collect();
            Ok((atoms::ok(), binaries).encode(env))
        }
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_sdiff<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 1 {
        return Err("SDIFF requires exactly 1 argument: keys");
    }

    let Ok(keys_list) = args[0].decode::<Vec<rustler::Binary>>() else {
        return Err("SDIFF keys must be a list of binaries");
    };

    let keys: Vec<&[u8]> = keys_list.iter().map(|b| b.as_slice()).collect();
    match inner.sdiff(db, &keys) {
        Ok(members) => {
            let binaries: Vec<rustler::Binary> = members
                .iter()
                .map(|m| {
                    let mut binary = rustler::types::OwnedBinary::new(m.len()).unwrap();
                    binary.as_mut_slice().copy_from_slice(m.as_slice());
                    binary.release(env)
                })
                .collect();
            Ok((atoms::ok(), binaries).encode(env))
        }
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_sintercard<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 1 {
        return Err("SINTERCARD requires exactly 1 argument: keys");
    }

    let Ok(keys_list) = args[0].decode::<Vec<rustler::Binary>>() else {
        return Err("SINTERCARD keys must be a list of binaries");
    };

    let keys: Vec<&[u8]> = keys_list.iter().map(|b| b.as_slice()).collect();
    match inner.sintercard(db, &keys) {
        Ok(count) => Ok((atoms::ok(), count).encode(env)),
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

// List commands
fn handle_llen<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 1 {
        return Err("LLEN requires exactly 1 argument: key");
    }

    let Ok(key) = args[0].decode::<rustler::Binary>() else {
        return Err("LLEN key must be a binary");
    };

    match inner.llen(db, key.as_slice()) {
        Ok(len) => Ok((atoms::ok(), len).encode(env)),
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_lrange<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 3 {
        return Err("LRANGE requires exactly 3 arguments: key, start, stop");
    }

    let (Ok(key), Ok(start), Ok(stop)) = (
        args[0].decode::<rustler::Binary>(),
        args[1].decode::<i64>(),
        args[2].decode::<i64>(),
    ) else {
        return Err("LRANGE key must be a binary, start and stop must be integers");
    };

    match inner.lrange(db, key.as_slice(), start, stop) {
        Ok(elements) => {
            let binaries: Vec<rustler::Binary> = elements
                .iter()
                .map(|e| {
                    let mut binary = rustler::types::OwnedBinary::new(e.len()).unwrap();
                    binary.as_mut_slice().copy_from_slice(e.as_slice());
                    binary.release(env)
                })
                .collect();
            Ok((atoms::ok(), binaries).encode(env))
        }
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

// Hash commands
fn handle_hget<'a>(
    env: rustler::Env<'a>,
    database: ReadDb<'_>,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 2 {
        return Err("HGET requires exactly 2 arguments: key, field");
    }

    let (Ok(key), Ok(field)) = (
        args[0].decode::<rustler::Binary>(),
        args[1].decode::<rustler::Binary>(),
    ) else {
        return Err("HGET key and field must be binaries");
    };

    let hash = database.hash(key.as_slice()).map_err(|_| WRONG_TYPE)?;
    let value = hash.and_then(|h| h.get(field.as_slice()));
    Ok((atoms::ok(), value.map(|v| field_binary(env, v))).encode(env))
}

fn handle_hmget<'a>(
    env: rustler::Env<'a>,
    database: ReadDb<'_>,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 2 {
        return Err("HMGET requires exactly 2 arguments: key, fields");
    }

    const INVALID: &str = "HMGET key must be a binary and fields must be a list of binaries";
    let key = args[0].decode::<Binary>().map_err(|_| INVALID)?;
    let hash = database.hash(key.as_slice());
    let mut fields = args[1];
    let mut results = Results::new();
    while !fields.is_empty_list() {
        let (field, rest) = fields.list_get_cell().map_err(|_| INVALID)?;
        fields = rest;
        let field = field.decode::<Binary>().map_err(|_| INVALID)?;
        if let Ok(hash) = hash {
            let value = hash.and_then(|h| h.get(field.as_slice()));
            results.push(value.map(|v| field_binary(env, v)).encode(env));
        }
    }
    hash.map_err(|_| WRONG_TYPE)?;
    Ok((atoms::ok(), list(env, &results)).encode(env))
}

fn handle_hgetall<'a>(
    env: rustler::Env<'a>,
    database: ReadDb<'_>,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 1 {
        return Err("HGETALL requires exactly 1 argument: key");
    }

    let Ok(key) = args[0].decode::<rustler::Binary>() else {
        return Err("HGETALL key must be a binary");
    };

    let mut result = Term::list_new_empty(env);
    if let Some(hash) = database.hash(key.as_slice()).map_err(|_| WRONG_TYPE)? {
        for (field, value) in hash.iter().rev() {
            result = result.list_prepend((field_binary(env, field), field_binary(env, value)));
        }
    }
    Ok((atoms::ok(), result).encode(env))
}

fn handle_hkeys<'a>(
    env: rustler::Env<'a>,
    database: ReadDb<'_>,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 1 {
        return Err("HKEYS requires exactly 1 argument: key");
    }

    let Ok(key) = args[0].decode::<rustler::Binary>() else {
        return Err("HKEYS key must be a binary");
    };

    let mut result = Term::list_new_empty(env);
    if let Some(hash) = database.hash(key.as_slice()).map_err(|_| WRONG_TYPE)? {
        for field in hash.keys().iter().rev() {
            result = result.list_prepend(field_binary(env, field));
        }
    }
    Ok((atoms::ok(), result).encode(env))
}

fn handle_hvals<'a>(
    env: rustler::Env<'a>,
    database: ReadDb<'_>,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 1 {
        return Err("HVALS requires exactly 1 argument: key");
    }

    let Ok(key) = args[0].decode::<rustler::Binary>() else {
        return Err("HVALS key must be a binary");
    };

    let mut result = Term::list_new_empty(env);
    if let Some(hash) = database.hash(key.as_slice()).map_err(|_| WRONG_TYPE)? {
        for (_, value) in hash.iter().rev() {
            result = result.list_prepend(field_binary(env, value));
        }
    }
    Ok((atoms::ok(), result).encode(env))
}

fn handle_hlen<'a>(
    env: rustler::Env<'a>,
    database: ReadDb<'_>,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 1 {
        return Err("HLEN requires exactly 1 argument: key");
    }

    let Ok(key) = args[0].decode::<rustler::Binary>() else {
        return Err("HLEN key must be a binary");
    };

    let hash = database.hash(key.as_slice()).map_err(|_| WRONG_TYPE)?;
    Ok((atoms::ok(), hash.map_or(0, |h| h.len())).encode(env))
}

fn handle_hexists<'a>(
    env: rustler::Env<'a>,
    database: ReadDb<'_>,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 2 {
        return Err("HEXISTS requires exactly 2 arguments: key, field");
    }

    let (Ok(key), Ok(field)) = (
        args[0].decode::<rustler::Binary>(),
        args[1].decode::<rustler::Binary>(),
    ) else {
        return Err("HEXISTS key and field must be binaries");
    };

    let hash = database.hash(key.as_slice()).map_err(|_| WRONG_TYPE)?;
    Ok((
        atoms::ok(),
        hash.is_some_and(|h| h.contains_key(field.as_slice())),
    )
        .encode(env))
}

fn handle_hfirst<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 2 && args.len() != 3 {
        return Err("HFIRST requires 2 arguments: key, count and optional range");
    }

    let (Ok(key), Ok(count)) = (args[0].decode::<rustler::Binary>(), args[1].decode::<u64>())
    else {
        return Err("HFIRST key must be a binary, count must be a non-negative integer");
    };

    let count = usize::try_from(count).map_err(|_| "HFIRST count is too large")?;
    match inner.hash_page(
        db,
        key.as_slice(),
        count,
        &lex_range(args.get(2))?,
        None,
        false,
    ) {
        Ok(entries) => {
            let encoded: Vec<(rustler::Binary, rustler::Binary)> = entries
                .iter()
                .map(|(field, value)| {
                    let mut field_bin = rustler::types::OwnedBinary::new(field.len()).unwrap();
                    field_bin.as_mut_slice().copy_from_slice(field.as_slice());
                    let mut value_bin = rustler::types::OwnedBinary::new(value.len()).unwrap();
                    value_bin.as_mut_slice().copy_from_slice(value.as_slice());
                    (field_bin.release(env), value_bin.release(env))
                })
                .collect();
            Ok((atoms::ok(), encoded).encode(env))
        }
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_hlast<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 2 && args.len() != 3 {
        return Err("HLAST requires 2 arguments: key, count and optional range");
    }

    let (Ok(key), Ok(count)) = (args[0].decode::<rustler::Binary>(), args[1].decode::<u64>())
    else {
        return Err("HLAST key must be a binary, count must be a non-negative integer");
    };

    let count = usize::try_from(count).map_err(|_| "HLAST count is too large")?;
    match inner.hash_page(
        db,
        key.as_slice(),
        count,
        &lex_range(args.get(2))?,
        None,
        true,
    ) {
        Ok(entries) => {
            let encoded: Vec<(rustler::Binary, rustler::Binary)> = entries
                .iter()
                .map(|(field, value)| {
                    let mut field_bin = rustler::types::OwnedBinary::new(field.len()).unwrap();
                    field_bin.as_mut_slice().copy_from_slice(field.as_slice());
                    let mut value_bin = rustler::types::OwnedBinary::new(value.len()).unwrap();
                    value_bin.as_mut_slice().copy_from_slice(value.as_slice());
                    (field_bin.release(env), value_bin.release(env))
                })
                .collect();
            Ok((atoms::ok(), encoded).encode(env))
        }
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_hnext<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 3 && args.len() != 4 {
        return Err("HNEXT requires 3 arguments: key, field, count and optional range");
    }

    let (Ok(key), Ok(field), Ok(count)) = (
        args[0].decode::<rustler::Binary>(),
        args[1].decode::<rustler::Binary>(),
        args[2].decode::<u64>(),
    ) else {
        return Err("HNEXT key and field must be binaries, count must be a non-negative integer");
    };

    let count = usize::try_from(count).map_err(|_| "HNEXT count is too large")?;
    match inner.hash_page(
        db,
        key.as_slice(),
        count,
        &lex_range(args.get(3))?,
        Some(field.as_slice()),
        false,
    ) {
        Ok(entries) => {
            let encoded: Vec<(rustler::Binary, rustler::Binary)> = entries
                .iter()
                .map(|(field, value)| {
                    let mut field_bin = rustler::types::OwnedBinary::new(field.len()).unwrap();
                    field_bin.as_mut_slice().copy_from_slice(field.as_slice());
                    let mut value_bin = rustler::types::OwnedBinary::new(value.len()).unwrap();
                    value_bin.as_mut_slice().copy_from_slice(value.as_slice());
                    (field_bin.release(env), value_bin.release(env))
                })
                .collect();
            Ok((atoms::ok(), encoded).encode(env))
        }
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_hprev<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 3 && args.len() != 4 {
        return Err("HPREV requires 3 arguments: key, field, count and optional range");
    }

    let (Ok(key), Ok(field), Ok(count)) = (
        args[0].decode::<rustler::Binary>(),
        args[1].decode::<rustler::Binary>(),
        args[2].decode::<u64>(),
    ) else {
        return Err("HPREV key and field must be binaries, count must be a non-negative integer");
    };

    let count = usize::try_from(count).map_err(|_| "HPREV count is too large")?;
    match inner.hash_page(
        db,
        key.as_slice(),
        count,
        &lex_range(args.get(3))?,
        Some(field.as_slice()),
        true,
    ) {
        Ok(entries) => {
            let encoded: Vec<(rustler::Binary, rustler::Binary)> = entries
                .iter()
                .map(|(field, value)| {
                    let mut field_bin = rustler::types::OwnedBinary::new(field.len()).unwrap();
                    field_bin.as_mut_slice().copy_from_slice(field.as_slice());
                    let mut value_bin = rustler::types::OwnedBinary::new(value.len()).unwrap();
                    value_bin.as_mut_slice().copy_from_slice(value.as_slice());
                    (field_bin.release(env), value_bin.release(env))
                })
                .collect();
            Ok((atoms::ok(), encoded).encode(env))
        }
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_hstrlen<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 2 {
        return Err("HSTRLEN requires exactly 2 arguments: key, field");
    }

    let (Ok(key), Ok(field)) = (
        args[0].decode::<rustler::Binary>(),
        args[1].decode::<rustler::Binary>(),
    ) else {
        return Err("HSTRLEN key and field must be binaries");
    };

    match inner.hstrlen(db, key.as_slice(), field.as_slice()) {
        Ok(len) => Ok((atoms::ok(), len).encode(env)),
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_hrandfield<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 3 {
        return Err("HRANDFIELD requires exactly 3 arguments: key, count, with_values");
    }

    let (Ok(key), Ok(count), Ok(with_values)) = (
        args[0].decode::<rustler::Binary>(),
        args[1].decode::<i64>(),
        args[2].decode::<bool>(),
    ) else {
        return Err("HRANDFIELD key must be a binary, count must be an integer, with_values must be a boolean");
    };

    match inner.hrandfield(db, key.as_slice(), count, with_values) {
        Ok(results) => {
            let elems: Vec<rustler::Term> = results
                .iter()
                .map(|(field, opt_value)| {
                    let mut field_bin = rustler::types::OwnedBinary::new(field.len()).unwrap();
                    field_bin.as_mut_slice().copy_from_slice(field.as_slice());

                    if with_values {
                        if let Some(value) = opt_value {
                            let mut value_bin =
                                rustler::types::OwnedBinary::new(value.len()).unwrap();
                            value_bin.as_mut_slice().copy_from_slice(value.as_slice());
                            (field_bin.release(env), value_bin.release(env)).encode(env)
                        } else {
                            field_bin.release(env).encode(env)
                        }
                    } else {
                        field_bin.release(env).encode(env)
                    }
                })
                .collect();
            Ok((atoms::ok(), elems).encode(env))
        }
        Err("WRONGTYPE Operation against a key holding the wrong kind of value") => {
            Err("WRONGTYPE: Operation against a key holding the wrong kind of value")
        }
        Err(reason) => Err(reason),
    }
}

// Sorted set commands
fn handle_zscore<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 2 {
        return Err("ZSCORE requires exactly 2 arguments: key, member");
    }

    let (Ok(key), Ok(member)) = (
        args[0].decode::<rustler::Binary>(),
        args[1].decode::<rustler::Binary>(),
    ) else {
        return Err("ZSCORE key and member must be binaries");
    };

    match inner.zscore(db, key.as_slice(), member.as_slice()) {
        Ok(Some(score)) => Ok((atoms::ok(), encode_score(env, score.into_inner())).encode(env)),
        Ok(None) => Ok((atoms::ok(), atoms::nil()).encode(env)),
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_zcard<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 1 {
        return Err("ZCARD requires exactly 1 argument: key");
    }

    let Ok(key) = args[0].decode::<rustler::Binary>() else {
        return Err("ZCARD key must be a binary");
    };

    match inner.zcard(db, key.as_slice()) {
        Ok(count) => Ok((atoms::ok(), count).encode(env)),
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_zrange<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 4 {
        return Err("ZRANGE requires exactly 4 arguments: key, start, stop, with_scores");
    }

    let (Ok(key), Ok(start), Ok(stop), Ok(with_scores)) = (
        args[0].decode::<rustler::Binary>(),
        args[1].decode::<i64>(),
        args[2].decode::<i64>(),
        args[3].decode::<bool>(),
    ) else {
        return Err("ZRANGE key must be a binary, start and stop must be integers, with_scores must be a boolean");
    };

    match inner.zrange(db, key.as_slice(), start, stop, with_scores) {
        Ok(members) => {
            let results: Vec<rustler::Term> = members
                .iter()
                .map(|(member, opt_score)| {
                    let mut member_bin = rustler::types::OwnedBinary::new(member.len()).unwrap();
                    member_bin.as_mut_slice().copy_from_slice(member.as_slice());
                    let member_term = member_bin.release(env);

                    if with_scores {
                        if let Some(score) = opt_score {
                            (member_term, encode_score(env, score.into_inner())).encode(env)
                        } else {
                            member_term.encode(env)
                        }
                    } else {
                        member_term.encode(env)
                    }
                })
                .collect();
            Ok((atoms::ok(), results).encode(env))
        }
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_zrangebyscore<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 4 {
        return Err("ZRANGEBYSCORE requires exactly 4 arguments: key, min, max, with_scores");
    }

    let (Ok(key), Ok(min), Ok(max), Ok(with_scores)) = (
        args[0].decode::<rustler::Binary>(),
        decode_range_score(args[1]),
        decode_range_score(args[2]),
        args[3].decode::<bool>(),
    ) else {
        return Err("ZRANGEBYSCORE key must be a binary, min and max must be floats, :pos_inf or :neg_inf, with_scores must be a boolean");
    };

    match inner.zrangebyscore(
        db,
        key.as_slice(),
        OrderedFloat(min),
        OrderedFloat(max),
        with_scores,
    ) {
        Ok(members) => {
            let results: Vec<rustler::Term> = members
                .iter()
                .map(|(member, opt_score)| {
                    let mut member_bin = rustler::types::OwnedBinary::new(member.len()).unwrap();
                    member_bin.as_mut_slice().copy_from_slice(member.as_slice());
                    let member_term = member_bin.release(env);

                    if with_scores {
                        if let Some(score) = opt_score {
                            (member_term, encode_score(env, score.into_inner())).encode(env)
                        } else {
                            member_term.encode(env)
                        }
                    } else {
                        member_term.encode(env)
                    }
                })
                .collect();
            Ok((atoms::ok(), results).encode(env))
        }
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_zrank<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 2 {
        return Err("ZRANK requires exactly 2 arguments: key, member");
    }

    let (Ok(key), Ok(member)) = (
        args[0].decode::<rustler::Binary>(),
        args[1].decode::<rustler::Binary>(),
    ) else {
        return Err("ZRANK key and member must be binaries");
    };

    match inner.zrank(db, key.as_slice(), member.as_slice()) {
        Ok(Some(rank)) => Ok((atoms::ok(), rank).encode(env)),
        Ok(None) => Ok((atoms::ok(), atoms::nil()).encode(env)),
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_zrevrank<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 2 {
        return Err("ZREVRANK requires exactly 2 arguments: key, member");
    }

    let (Ok(key), Ok(member)) = (
        args[0].decode::<rustler::Binary>(),
        args[1].decode::<rustler::Binary>(),
    ) else {
        return Err("ZREVRANK key and member must be binaries");
    };

    match inner.zrevrank(db, key.as_slice(), member.as_slice()) {
        Ok(Some(rank)) => Ok((atoms::ok(), rank).encode(env)),
        Ok(None) => Ok((atoms::ok(), atoms::nil()).encode(env)),
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_zcount<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 3 {
        return Err("ZCOUNT requires exactly 3 arguments: key, min, max");
    }

    let (Ok(key), Ok(min), Ok(max)) = (
        args[0].decode::<rustler::Binary>(),
        args[1].decode::<f64>(),
        args[2].decode::<f64>(),
    ) else {
        return Err("ZCOUNT key must be a binary, min and max must be floats");
    };

    match inner.zcount(db, key.as_slice(), OrderedFloat(min), OrderedFloat(max)) {
        Ok(count) => Ok((atoms::ok(), count).encode(env)),
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_zfirst<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 2 && args.len() != 3 {
        return Err("ZFIRST requires 2 arguments: key, count and optional range");
    }

    let (Ok(key), Ok(count)) = (args[0].decode::<rustler::Binary>(), args[1].decode::<u64>())
    else {
        return Err("ZFIRST key must be a binary, count must be a non-negative integer");
    };

    let count = usize::try_from(count).map_err(|_| "ZFIRST count is too large")?;
    match inner.zset_page(
        db,
        key.as_slice(),
        count,
        &lex_range(args.get(2))?,
        None,
        false,
    ) {
        Ok(entries) => {
            let encoded: Vec<(rustler::Term, rustler::Binary)> = entries
                .iter()
                .map(|(score, member)| {
                    let mut member_bin = rustler::types::OwnedBinary::new(member.len()).unwrap();
                    member_bin.as_mut_slice().copy_from_slice(member.as_slice());
                    (
                        encode_score(env, score.into_inner()),
                        member_bin.release(env),
                    )
                })
                .collect();
            Ok((atoms::ok(), encoded).encode(env))
        }
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_zlast<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 2 && args.len() != 3 {
        return Err("ZLAST requires 2 arguments: key, count and optional range");
    }

    let (Ok(key), Ok(count)) = (args[0].decode::<rustler::Binary>(), args[1].decode::<u64>())
    else {
        return Err("ZLAST key must be a binary, count must be a non-negative integer");
    };

    let count = usize::try_from(count).map_err(|_| "ZLAST count is too large")?;
    match inner.zset_page(
        db,
        key.as_slice(),
        count,
        &lex_range(args.get(2))?,
        None,
        true,
    ) {
        Ok(entries) => {
            let encoded: Vec<(rustler::Term, rustler::Binary)> = entries
                .iter()
                .map(|(score, member)| {
                    let mut member_bin = rustler::types::OwnedBinary::new(member.len()).unwrap();
                    member_bin.as_mut_slice().copy_from_slice(member.as_slice());
                    (
                        encode_score(env, score.into_inner()),
                        member_bin.release(env),
                    )
                })
                .collect();
            Ok((atoms::ok(), encoded).encode(env))
        }
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_znext<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 3 && args.len() != 4 {
        return Err("ZNEXT requires 3 arguments: key, member, count and optional range");
    }

    let (Ok(key), Ok(member), Ok(count)) = (
        args[0].decode::<rustler::Binary>(),
        args[1].decode::<rustler::Binary>(),
        args[2].decode::<u64>(),
    ) else {
        return Err("ZNEXT key and member must be binaries, count must be a non-negative integer");
    };

    let count = usize::try_from(count).map_err(|_| "ZNEXT count is too large")?;
    match inner.zset_page(
        db,
        key.as_slice(),
        count,
        &lex_range(args.get(3))?,
        Some(member.as_slice()),
        false,
    ) {
        Ok(entries) => {
            let encoded: Vec<(rustler::Term, rustler::Binary)> = entries
                .iter()
                .map(|(score, member)| {
                    let mut member_bin = rustler::types::OwnedBinary::new(member.len()).unwrap();
                    member_bin.as_mut_slice().copy_from_slice(member.as_slice());
                    (
                        encode_score(env, score.into_inner()),
                        member_bin.release(env),
                    )
                })
                .collect();
            Ok((atoms::ok(), encoded).encode(env))
        }
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}

fn handle_zprev<'a>(
    env: rustler::Env<'a>,
    inner: &StorageInner,
    db: u64,
    args: &[rustler::Term<'a>],
) -> ReadResult<'a> {
    if args.len() != 3 && args.len() != 4 {
        return Err("ZPREV requires 3 arguments: key, member, count and optional range");
    }

    let (Ok(key), Ok(member), Ok(count)) = (
        args[0].decode::<rustler::Binary>(),
        args[1].decode::<rustler::Binary>(),
        args[2].decode::<u64>(),
    ) else {
        return Err("ZPREV key and member must be binaries, count must be a non-negative integer");
    };

    let count = usize::try_from(count).map_err(|_| "ZPREV count is too large")?;
    match inner.zset_page(
        db,
        key.as_slice(),
        count,
        &lex_range(args.get(3))?,
        Some(member.as_slice()),
        true,
    ) {
        Ok(entries) => {
            let encoded: Vec<(rustler::Term, rustler::Binary)> = entries
                .iter()
                .map(|(score, member)| {
                    let mut member_bin = rustler::types::OwnedBinary::new(member.len()).unwrap();
                    member_bin.as_mut_slice().copy_from_slice(member.as_slice());
                    (
                        encode_score(env, score.into_inner()),
                        member_bin.release(env),
                    )
                })
                .collect();
            Ok((atoms::ok(), encoded).encode(env))
        }
        Err(_) => Err("WRONGTYPE: Operation against a key holding the wrong kind of value"),
    }
}
