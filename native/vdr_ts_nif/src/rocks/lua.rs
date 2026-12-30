use super::*;
use crate::{
    matcher::{
        lua::{Backend, ScanWindow},
        ScanRows, ScanSource,
    },
    mutations,
    storage::lua,
};
use collections::Read;
use mlua::{Error as LuaError, IntoLua, Lua, MultiValue, Result as LuaResult, Table, Value};

pub(super) struct Runtime {
    lua: Lua,
    instructions: u64,
}

#[rustler::nif(name = "rocks_lua_new", schedule = "DirtyCpu")]
fn lua_new(env: Env, store: ResourceArc<Store>, instructions: u64, memory: usize) -> Atom {
    store.monitor(Some(env), &env.pid());
    *store.lua.lock().unwrap_or_else(|e| e.into_inner()) = Some(Runtime {
        lua: lua::build_lua::<Runtime>(memory),
        instructions,
    });
    ok()
}

#[rustler::nif(name = "rocks_lua_compile", schedule = "DirtyCpu")]
fn lua_compile<'a>(env: Env<'a>, store: &Store, script: Binary) -> NifResult<Term<'a>> {
    let runtime = store.lua.lock().unwrap_or_else(|e| e.into_inner());
    let runtime = runtime.as_ref().ok_or(Error::BadArg)?;
    Ok(crate::compile_script(env, &runtime.lua, script))
}

struct Session<'db, 'a> {
    batch: &'a mut Batch<'db>,
    number: u64,
    write: bool,
    scratch: rustler::OwnedEnv,
}

// Lua callbacks run synchronously on the dirty scheduler holding this transaction.
struct Active<'a>(&'a mut (dyn Access + 'a));
impl<'a, 'b: 'a> scoped_tls_hkt::ReborrowMut<'a> for Active<'b> {
    type Result = Active<'a>;
    fn reborrow_mut(&'a mut self) -> Active<'a> {
        Active(self.0)
    }
}
scoped_tls_hkt::scoped_thread_local!(static mut ACTIVE: for<'a> Active<'a>);

trait Access {
    fn read(&mut self, lua: &Lua, name: &str, args: MultiValue) -> LuaResult<Value>;
    fn write(&mut self, lua: &Lua, name: &str, args: MultiValue) -> LuaResult<Value>;
    fn page(&mut self, window: ScanWindow) -> LuaResult<ScanRows>;
}

#[rustler::nif(name = "rocks_lua_run", schedule = "DirtyIo")]
fn lua_run<'a>(env: Env<'a>, store: &Store, number: u64, script: Term<'a>) -> NifResult<Term<'a>> {
    let guard = store.db.read();
    let db = guard.as_ref().ok_or_else(|| failure(closed()))?;
    let mut batch = begin(db, &WriteOptions::default());
    run(env, store, &mut batch, number, script, false)
}

pub(super) fn run<'a>(
    env: Env<'a>,
    store: &Store,
    batch: &mut Batch,
    number: u64,
    script: Term<'a>,
    write: bool,
) -> NifResult<Term<'a>> {
    let runtime = store.lua.lock().unwrap_or_else(|e| e.into_inner());
    let runtime = runtime.as_ref().ok_or(Error::BadArg)?;
    let mut session = Session {
        batch,
        number,
        write,
        scratch: rustler::OwnedEnv::new(),
    };
    let lua = &runtime.lua;
    lua::start_script(runtime.instructions);
    let result = ACTIVE.set(Active(&mut session), || crate::run_script(lua, script));
    let reply = crate::lua_result(env, result.map_err(|e| e.to_string()));
    Ok(reply)
}

impl Backend for Runtime {
    fn commands(lua: &Lua) -> LuaResult<(Table, mlua::Function)> {
        let ts = lua.create_table()?;
        for name in [
            "get",
            "first",
            "last",
            "next",
            "prev",
            "llen",
            "lrange",
            "smembers",
            "scard",
            "sismember",
            "smismember",
            "srandmember",
            "sfirst",
            "slast",
            "snext",
            "sprev",
            "sunion",
            "sinter",
            "sdiff",
            "sintercard",
            "hget",
            "hmget",
            "hgetall",
            "hkeys",
            "hvals",
            "hlen",
            "hexists",
            "hstrlen",
            "hfirst",
            "hlast",
            "hnext",
            "hprev",
            "hrandfield",
            "zscore",
            "zcard",
            "zrange",
            "zrangebyscore",
            "zrank",
            "zrevrank",
            "zcount",
            "zfirst",
            "zlast",
            "znext",
            "zprev",
        ] {
            ts.set(
                name,
                lua.create_function(move |lua, args| ACTIVE.with(|tx| tx.0.read(lua, name, args)))?,
            )?;
        }
        for name in ["set", "setnx", "incr", "incrby", "hincrby"]
            .into_iter()
            .chain(mutations::COMMANDS.iter().copied())
        {
            ts.set(
                name,
                lua.create_function(move |lua, args| {
                    ACTIVE.with(|tx| tx.0.write(lua, name, args))
                })?,
            )?;
        }
        let next = ts.get("next")?;
        Ok((ts, next))
    }

    fn page<T>(
        _: &Lua,
        window: ScanWindow,
        read: impl FnOnce(ScanSource, usize) -> LuaResult<T>,
    ) -> LuaResult<T> {
        ACTIVE.with(|tx| read(ScanSource::Rows(tx.0.page(window)?), 512))
    }
}

fn storage_error(err: Error) -> LuaError {
    match err {
        Error::Term(reason) => rustler::OwnedEnv::new().run(|env| {
            let term = reason.encode(env);
            let message = match term.decode::<Atom>() {
                Ok(a) if a == wrongtype() => {
                    "WRONGTYPE Operation against a key holding the wrong kind of value".into()
                }
                Ok(a) if a == not_found() => "no such key".into(),
                Ok(a) if a == sample_limit() => SAMPLE_LIMIT.into(),
                Ok(a) if a == same_database() => "source and destination are the same".into(),
                _ => term
                    .decode::<String>()
                    .unwrap_or_else(|_| format!("{term:?}")),
            };
            LuaError::runtime(message)
        }),
        _ => LuaError::runtime("invalid storage command or arguments"),
    }
}

impl Access for Session<'_, '_> {
    fn page(&mut self, window: ScanWindow) -> LuaResult<ScanRows> {
        self.scratch.clear();
        self.scratch
            .run(|env| {
                let view = self.batch.writes.snapshot();
                collections::page(&view, self.number, window.encode(env), 513)
            })
            .map_err(storage_error)
    }

    fn read(&mut self, lua: &Lua, name: &str, args: MultiValue) -> LuaResult<Value> {
        self.scratch.clear();
        self.scratch.run(|env| {
            let view = self.batch.writes.snapshot();
            let db = physical(&view, self.number).map_err(storage_error)?;
            let b = |s: &mlua::String| binary(env, &s.as_bytes());
            let rows = |t: Table| {
                t.sequence_values::<mlua::String>()
                    .map(|v| v.map(|s| b(&s)))
                    .collect::<LuaResult<Vec<_>>>()
            };
            let bound = |n: f64| {
                rustler::atoms! { neg_inf, pos_inf }
                if n == f64::NEG_INFINITY {
                    neg_inf().encode(env)
                } else if n == f64::INFINITY {
                    pos_inf().encode(env)
                } else {
                    n.encode(env)
                }
            };
            use mlua::String as Str;
            use Read::*;
            let cmd = match name {
                "first" | "last" | "next" | "prev" | "sfirst" | "slast" | "snext" | "sprev"
                | "hfirst" | "hlast" | "hnext" | "hprev" | "zfirst" | "zlast" | "znext"
                | "zprev" => {
                    let mut args = args;
                    let key = if matches!(name, "first" | "last" | "next" | "prev") {
                        None
                    } else {
                        Some(lua.unpack::<Str>(args.pop_front().unwrap_or_default())?)
                    };
                    let after = if name.ends_with("next") || name.ends_with("prev") {
                        Some(lua.unpack::<Str>(args.pop_front().unwrap_or_default())?)
                    } else {
                        None
                    };
                    let (count, opts): (usize, Option<Table>) = lua.unpack_multi(args)?;
                    let range = lua::lex_range(opts)?;
                    let bounds = crate::matcher::page_bounds(
                        env,
                        &range,
                        after.as_ref().map(Str::as_bytes).as_deref(),
                        name.ends_with("last") || name.ends_with("prev"),
                    )
                    .decode()
                    .map_err(storage_error)?;
                    let Some(key) = key else {
                        let table = lua.create_table()?;
                        let mut i = 0;
                        scan_rows(&view, root(db, &[]), bounds, count, |k, _| {
                            i += 1;
                            table
                                .raw_set(i, lua.create_string(k).map_err(|_| Error::BadArg)?)
                                .map_err(|_| Error::BadArg)
                        })
                        .map_err(storage_error)?;
                        return Ok(Value::Table(table));
                    };
                    match name.as_bytes()[0] {
                        b's' => Spage(b(&key), bounds, count),
                        b'h' => Hpage(b(&key), bounds, count),
                        _ => Zpage(b(&key), bounds, count),
                    }
                }
                "sunion" | "sinter" | "sdiff" | "sintercard" => {
                    let keys = rows(lua.unpack_multi(args)?)?;
                    match name {
                        "sunion" => Sunion(keys),
                        "sinter" => Sinter(keys),
                        "sdiff" => Sdiff(keys),
                        _ => Sintercard(keys),
                    }
                }
                _ => {
                    let mut args = args;
                    let key = b(&lua.unpack::<Str>(args.pop_front().unwrap_or_default())?);
                    match name {
                        "get" => Get(key),
                        "llen" => Llen(key),
                        "scard" => Scard(key),
                        "smembers" => Smembers(key),
                        "hgetall" => Hgetall(key),
                        "hkeys" => Hkeys(key),
                        "hvals" => Hvals(key),
                        "hlen" => Hlen(key),
                        "zcard" => Zcard(key),
                        "hmget" => Hmget(key, rows(lua.unpack_multi(args)?)?),
                        "smismember" => Smismember(key, rows(lua.unpack_multi(args)?)?),
                        "srandmember" => Srandmember(key, lua.unpack_multi(args)?),
                        "hrandfield" => {
                            let (n, v) = lua.unpack_multi(args)?;
                            Hrandfield(key, n, v)
                        }
                        "lrange" | "zrange" => {
                            let (lo, hi) = lua.unpack_multi(args)?;
                            if name == "lrange" {
                                Lrange(key, lo, hi)
                            } else {
                                Zrange(key, lo, hi, true)
                            }
                        }
                        "zcount" | "zrangebyscore" => {
                            let (lo, hi) = lua.unpack_multi(args)?;
                            if name == "zcount" {
                                Zcount(key, bound(lo), bound(hi))
                            } else {
                                Zrangebyscore(key, bound(lo), bound(hi), true)
                            }
                        }
                        _ => {
                            let member = b(&lua.unpack_multi::<Str>(args)?);
                            match name {
                                "sismember" => Sismember(key, member),
                                "hget" => Hget(key, member),
                                "hexists" => Hexists(key, member),
                                "hstrlen" => Hstrlen(key, member),
                                "zscore" => Zscore(key, member),
                                "zrank" => Zrank(key, member),
                                "zrevrank" => Zrevrank(key, member),
                                _ => return Err(LuaError::runtime("unknown read")),
                            }
                        }
                    }
                }
            };
            let result = collections::read(env, &view, db, cmd).map_err(storage_error)?;
            reply(lua, result, name)
        })
    }

    fn write(&mut self, lua: &Lua, name: &str, args: MultiValue) -> LuaResult<Value> {
        if !self.write {
            return Err(LuaError::runtime("write requires write_tx"));
        }
        let args = mutations::lua_args(args)?;
        self.scratch.clear();
        self.scratch.run(|env| {
            let term = self
                .batch
                .attempt(|tx| writes::execute(env, tx, self.number, name, &args, true))
                .map_err(storage_error)?;
            reply(lua, term, name)
        })
    }
}

fn reply(lua: &Lua, term: Term, name: &str) -> LuaResult<Value> {
    if term.is_list() {
        let table = lua.create_table()?;
        for (i, item) in term
            .into_list_iterator()
            .map_err(storage_error)?
            .enumerate()
        {
            if name == "hgetall" {
                let (k, v) = item.decode::<(Binary, Binary)>().map_err(storage_error)?;
                table.raw_set(lua.create_string(&*k)?, lua.create_string(&*v)?)?;
            } else {
                let mut value = reply(lua, item, name)?;
                if value.is_nil() && matches!(name, "hgetdel" | "bitfield") {
                    value = Value::Boolean(false)
                }
                table.raw_set(i + 1, value)?;
            }
        }
        return Ok(Value::Table(table));
    }
    if let Ok((a, b)) = term.decode::<(Term, Term)>() {
        return lua
            .create_sequence_from([reply(lua, a, name)?, reply(lua, b, name)?])?
            .into_lua(lua);
    }
    if term == rustler::types::atom::nil().encode(term.get_env()) {
        return Ok(Value::Nil);
    }
    if let Ok(b) = term.decode::<Binary>() {
        return lua.create_string(&*b)?.into_lua(lua);
    }
    if let Ok(b) = term.decode::<bool>() {
        return b.into_lua(lua);
    }
    if let Ok(n) = term.decode::<i64>() {
        return n.into_lua(lua);
    }
    crate::write_commands::decode_score(term)
        .map_err(storage_error)?
        .into_lua(lua)
}
