use crate::storage::StorageInner;
use mlua::{Lua, Value as LuaValue};
use ordered_float::OrderedFloat;
use std::cell::Cell;

pub fn lex_range(opts: Option<mlua::Table>) -> mlua::Result<super::LexRange> {
    use super::{Bytes, LexRange};
    use std::ops::Bound;
    let Some(opts) = opts else {
        return Ok(LexRange::default());
    };
    for pair in opts.clone().pairs::<String, LuaValue>() {
        let (key, _) = pair?;
        if !matches!(key.as_str(), "prefix" | "min" | "max") {
            return Err(mlua::Error::runtime("unknown range option"));
        }
    }
    if let Some(prefix) = opts.raw_get::<Option<mlua::String>>("prefix")? {
        if opts.contains_key("min")? || opts.contains_key("max")? {
            return Err(mlua::Error::runtime("expected prefix or min/max bounds"));
        }
        return Ok(LexRange::prefix(&prefix.as_bytes()));
    }
    let bound = |name| -> mlua::Result<Bound<Bytes>> {
        let Some(pair) = opts.raw_get::<Option<mlua::Table>>(name)? else {
            return Ok(Bound::Unbounded);
        };
        let value = Bytes::new(&pair.raw_get::<mlua::String>(2)?.as_bytes());
        match pair.raw_get::<String>(1)?.as_str() {
            "included" => Ok(Bound::Included(value)),
            "excluded" => Ok(Bound::Excluded(value)),
            _ => Err(mlua::Error::runtime("invalid range bound")),
        }
    };
    Ok(LexRange {
        min: bound("min")?,
        max: bound("max")?,
    })
}

thread_local! {
    static ACTIVE_READ: Cell<Option<(*const StorageInner, u64)>> = const { Cell::new(None) };
    static ACTIVE_WRITE: Cell<Option<(*mut StorageInner, u64)>> = const { Cell::new(None) };
    pub(crate) static INSTRUCTION_BLOCKS: Cell<u64> = const { Cell::new(0) };
}

struct ActiveTransaction;

impl Drop for ActiveTransaction {
    fn drop(&mut self) {
        ACTIVE_READ.set(None);
        ACTIVE_WRITE.set(None);
    }
}

/// Helper function to extract storage and db from Lua context
pub(crate) fn get_tx_ctx(_lua_ctx: &mlua::Lua) -> mlua::Result<(&StorageInner, u64)> {
    let (ptr, db) = ACTIVE_READ
        .get()
        .ok_or_else(|| mlua::Error::runtime("no active read transaction"))?;
    // The synchronous callback runs on the thread holding the storage lock.
    // ActiveTransaction clears the pointer before tx returns or unwinds.
    let storage = unsafe { &*ptr };
    Ok((storage, db))
}

fn write<T>(
    apply: impl FnOnce(&mut StorageInner, u64) -> Result<T, &'static str>,
) -> mlua::Result<T> {
    let (ptr, db) = ACTIVE_WRITE
        .get()
        .ok_or_else(|| mlua::Error::runtime("write requires write_tx"))?;
    // Only write_tx installs this pointer under an exclusive lock. The callback
    // calls storage methods synchronously and never reenters Lua with this borrow.
    apply(unsafe { &mut *ptr }, db).map_err(mlua::Error::runtime)
}

fn register_writes(lua: &Lua, ts: &mlua::Table) -> mlua::Result<()> {
    use mlua::String as Str;
    ts.set(
        "set",
        lua.create_function(|_, (key, value): (Str, Str)| {
            write(|s, db| {
                s.set(db, &key.as_bytes(), &value.as_bytes());
                Ok(true)
            })
        })?,
    )?;
    ts.set(
        "setnx",
        lua.create_function(|_, (key, value): (Str, Str)| {
            write(|s, db| Ok(s.setnx(db, &key.as_bytes(), &value.as_bytes())))
        })?,
    )?;
    ts.set(
        "incr",
        lua.create_function(|_, key: Str| write(|s, db| s.incr(db, &key.as_bytes())))?,
    )?;
    ts.set(
        "incrby",
        lua.create_function(|_, (key, n): (Str, i64)| {
            write(|s, db| s.incrby(db, &key.as_bytes(), n))
        })?,
    )?;
    ts.set(
        "hincrby",
        lua.create_function(|_, (key, field, n): (Str, Str, i64)| {
            write(|s, db| s.hincrby(db, &key.as_bytes(), &field.as_bytes(), n))
        })?,
    )?;
    for &name in crate::mutations::COMMANDS {
        ts.set(
            name,
            lua.create_function(move |lua, args: mlua::MultiValue| {
                let args = crate::mutations::lua_args(args)?;
                let result = write(|s, db| crate::mutations::apply(s, db, name, &args))?;
                result.into_lua(lua)
            })?,
        )?;
    }
    Ok(())
}

#[cfg(feature = "rocksdb")]
pub fn start_script(instructions: u64) {
    INSTRUCTION_BLOCKS.set(instructions.div_ceil(10_000).saturating_sub(1));
}

/// Create and initialize a new Lua VM with all ts.* functions
pub fn new_lua(memory: usize) -> Lua {
    build_lua::<StorageInner>(memory)
}

pub fn build_lua<B: crate::Backend>(memory: usize) -> Lua {
    let lua = Lua::new_with(
        mlua::StdLib::TABLE | mlua::StdLib::STRING | mlua::StdLib::MATH | mlua::StdLib::JIT,
        mlua::LuaOptions::default(),
    )
    .expect("Failed to initialize Lua");
    // Compiled traces can skip instruction hooks.
    lua.load("jit.off()").exec().expect("Failed to disable JIT");

    let (ts_table, next_fn) = B::commands(&lua).expect("register storage commands");
    crate::matcher::lua::register::<B>(&lua, &ts_table, next_fn, memory)
        .expect("register cursor commands");
    lua.globals()
        .set("ts", ts_table)
        .expect("Failed to set ts global");

    let globals: mlua::Table = lua
        .load(
            r#"
        local base = {
            assert = assert, error = error, ipairs = ipairs, next = next, pairs = pairs,
            select = select, tonumber = tonumber, tostring = tostring, type = type,
            unpack = unpack, setmetatable = setmetatable
        }
        local function library(original)
            local proxy = newproxy(true)
            local meta = getmetatable(proxy)
            meta.__index = original
            meta.__metatable = false
            return proxy
        end
        base.ts, base.math = library(ts), library(math)
        base.table, base.string = library(table), library(string)
        base._G = base
        return base
    "#,
        )
        .eval()
        .expect("Failed to initialize script globals");
    lua.set_globals(globals)
        .expect("Failed to install script globals");
    lua.set_global_hook(
        mlua::HookTriggers::new().every_nth_instruction(10_000),
        |_, _| {
            let remaining = INSTRUCTION_BLOCKS.get();
            if remaining == 0 {
                return Err(mlua::Error::runtime("Lua instruction limit exceeded"));
            }
            INSTRUCTION_BLOCKS.set(remaining - 1);
            Ok(mlua::VmState::Continue)
        },
    )
    .expect("Failed to install Lua instruction hook");

    lua.set_memory_limit(memory)
        .expect("Failed to limit Lua memory");
    lua
}

impl StorageInner {
    /// Execute a script while the storage lock is held.
    pub fn tx(
        &self,
        db: u64,
        lua: &Lua,
        run: impl FnOnce(&Lua) -> mlua::Result<LuaValue>,
    ) -> Result<LuaValue, String> {
        INSTRUCTION_BLOCKS.set(self.instruction_blocks.saturating_sub(1));
        let _active = ActiveTransaction;
        ACTIVE_READ.set(Some((self, db)));
        run(lua).map_err(|e| e.to_string())
    }

    pub fn write_tx(
        &mut self,
        db: u64,
        lua: &Lua,
        run: impl FnOnce(&Lua) -> mlua::Result<LuaValue>,
    ) -> Result<LuaValue, String> {
        INSTRUCTION_BLOCKS.set(self.instruction_blocks.saturating_sub(1));
        let _active = ActiveTransaction;
        let ptr = self as *mut StorageInner;
        ACTIVE_READ.set(Some((ptr, db)));
        ACTIVE_WRITE.set(Some((ptr, db)));
        run(lua).map_err(|e| e.to_string())
    }
}

pub(crate) fn memory_commands(lua: &Lua) -> mlua::Result<(mlua::Table, mlua::Function)> {
    // Create ts.get function once
    let get_fn = lua
        .create_function(|lua_ctx, key: mlua::String| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            let key_bytes = key.as_bytes();

            match storage.get(db, &key_bytes) {
                Ok(Some(value)) => {
                    let bytes = value.as_slice();
                    Ok(Some(lua_ctx.create_string(bytes)?))
                }
                Ok(None) => Ok(None),
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create get function");

    // Key iteration functions
    let first_fn = lua
        .create_function(|lua_ctx, (count, opts): (usize, Option<mlua::Table>)| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            let keys = storage.key_page(db, count, &lex_range(opts)?, None, false);
            let table = lua_ctx.create_table()?;
            for (i, key) in keys.iter().enumerate() {
                table.set(i + 1, lua_ctx.create_string(key.as_slice())?)?;
            }
            Ok(table)
        })
        .expect("Failed to create first");

    let last_fn = lua
        .create_function(|lua_ctx, (count, opts): (usize, Option<mlua::Table>)| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            let keys = storage.key_page(db, count, &lex_range(opts)?, None, true);
            let table = lua_ctx.create_table()?;
            for (i, key) in keys.iter().enumerate() {
                table.set(i + 1, lua_ctx.create_string(key.as_slice())?)?;
            }
            Ok(table)
        })
        .expect("Failed to create last");

    let next_fn = lua
        .create_function(
            |lua_ctx, (key, count, opts): (mlua::String, usize, Option<mlua::Table>)| {
                let (storage, db) = get_tx_ctx(lua_ctx)?;
                let keys =
                    storage.key_page(db, count, &lex_range(opts)?, Some(&key.as_bytes()), false);
                let table = lua_ctx.create_table()?;
                for (i, key) in keys.iter().enumerate() {
                    table.set(i + 1, lua_ctx.create_string(key.as_slice())?)?;
                }
                Ok(table)
            },
        )
        .expect("Failed to create next");

    let prev_fn = lua
        .create_function(
            |lua_ctx, (key, count, opts): (mlua::String, usize, Option<mlua::Table>)| {
                let (storage, db) = get_tx_ctx(lua_ctx)?;
                let keys =
                    storage.key_page(db, count, &lex_range(opts)?, Some(&key.as_bytes()), true);
                let table = lua_ctx.create_table()?;
                for (i, key) in keys.iter().enumerate() {
                    table.set(i + 1, lua_ctx.create_string(key.as_slice())?)?;
                }
                Ok(table)
            },
        )
        .expect("Failed to create prev");

    // Create ts.hget function once
    let hget_fn = lua
        .create_function(|lua_ctx, (key, field): (mlua::String, mlua::String)| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            let key_bytes = key.as_bytes();
            let field_bytes = field.as_bytes();

            match storage.hget(db, &key_bytes, &field_bytes) {
                Ok(Some(value)) => {
                    let bytes = value.as_slice();
                    Ok(Some(lua_ctx.create_string(bytes)?))
                }
                Ok(None) => Ok(None),
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create hget function");

    // List functions
    let llen_fn = lua
        .create_function(|lua_ctx, key: mlua::String| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            match storage.llen(db, &key.as_bytes()) {
                Ok(len) => Ok(len as i64),
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create llen");

    let lrange_fn = lua
        .create_function(|lua_ctx, (key, start, stop): (mlua::String, i64, i64)| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            match storage.lrange(db, &key.as_bytes(), start, stop) {
                Ok(elements) => {
                    let table = lua_ctx.create_table()?;
                    for (i, elem) in elements.enumerate() {
                        table.set(i + 1, lua_ctx.create_string(elem.as_slice())?)?;
                    }
                    Ok(table)
                }
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create lrange");

    // Set functions
    let smembers_fn = lua
        .create_function(|lua_ctx, key: mlua::String| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            match storage.smembers(db, &key.as_bytes()) {
                Ok(members) => {
                    let table = lua_ctx.create_table()?;
                    for (i, member) in members.enumerate() {
                        table.set(i + 1, lua_ctx.create_string(member.as_slice())?)?;
                    }
                    Ok(table)
                }
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create smembers");

    let sismember_fn = lua
        .create_function(|lua_ctx, (key, member): (mlua::String, mlua::String)| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            match storage.sismember(db, &key.as_bytes(), &member.as_bytes()) {
                Ok(is_member) => Ok(is_member),
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create sismember");

    let scard_fn = lua
        .create_function(|lua_ctx, key: mlua::String| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            match storage.scard(db, &key.as_bytes()) {
                Ok(count) => Ok(count as i64),
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create scard");

    let sfirst_fn = lua
        .create_function(
            |lua_ctx, (key, count, opts): (mlua::String, usize, Option<mlua::Table>)| {
                let (storage, db) = get_tx_ctx(lua_ctx)?;
                match storage.set_page(db, &key.as_bytes(), count, &lex_range(opts)?, None, false) {
                    Ok(members) => {
                        let table = lua_ctx.create_table()?;
                        for (i, member) in members.iter().enumerate() {
                            table.set(i + 1, lua_ctx.create_string(member.as_slice())?)?;
                        }
                        Ok(table)
                    }
                    Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
                }
            },
        )
        .expect("Failed to create sfirst");

    let slast_fn = lua
        .create_function(
            |lua_ctx, (key, count, opts): (mlua::String, usize, Option<mlua::Table>)| {
                let (storage, db) = get_tx_ctx(lua_ctx)?;
                match storage.set_page(db, &key.as_bytes(), count, &lex_range(opts)?, None, true) {
                    Ok(members) => {
                        let table = lua_ctx.create_table()?;
                        for (i, member) in members.iter().enumerate() {
                            table.set(i + 1, lua_ctx.create_string(member.as_slice())?)?;
                        }
                        Ok(table)
                    }
                    Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
                }
            },
        )
        .expect("Failed to create slast");

    let snext_fn = lua
        .create_function(
            |lua_ctx,
             (key, member, count, opts): (
                mlua::String,
                mlua::String,
                usize,
                Option<mlua::Table>,
            )| {
                let (storage, db) = get_tx_ctx(lua_ctx)?;
                match storage.set_page(
                    db,
                    &key.as_bytes(),
                    count,
                    &lex_range(opts)?,
                    Some(&member.as_bytes()),
                    false,
                ) {
                    Ok(members) => {
                        let table = lua_ctx.create_table()?;
                        for (i, member) in members.iter().enumerate() {
                            table.set(i + 1, lua_ctx.create_string(member.as_slice())?)?;
                        }
                        Ok(table)
                    }
                    Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
                }
            },
        )
        .expect("Failed to create snext");

    let sprev_fn = lua
        .create_function(
            |lua_ctx,
             (key, member, count, opts): (
                mlua::String,
                mlua::String,
                usize,
                Option<mlua::Table>,
            )| {
                let (storage, db) = get_tx_ctx(lua_ctx)?;
                match storage.set_page(
                    db,
                    &key.as_bytes(),
                    count,
                    &lex_range(opts)?,
                    Some(&member.as_bytes()),
                    true,
                ) {
                    Ok(members) => {
                        let table = lua_ctx.create_table()?;
                        for (i, member) in members.iter().enumerate() {
                            table.set(i + 1, lua_ctx.create_string(member.as_slice())?)?;
                        }
                        Ok(table)
                    }
                    Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
                }
            },
        )
        .expect("Failed to create sprev");

    let smismember_fn = lua
        .create_function(|lua_ctx, (key, members): (mlua::String, mlua::Table)| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            let mut member_vec = Vec::new();
            for pair in members.pairs::<i64, mlua::String>() {
                let (_, member) = pair?;
                member_vec.push(member.as_bytes().to_vec());
            }
            let member_refs: Vec<&[u8]> = member_vec.iter().map(|v| v.as_slice()).collect();
            match storage.smismember(db, &key.as_bytes(), &member_refs) {
                Ok(results) => {
                    let table = lua_ctx.create_table()?;
                    for (i, result) in results.iter().enumerate() {
                        table.set(i + 1, *result)?;
                    }
                    Ok(table)
                }
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create smismember");

    let srandmember_fn = lua
        .create_function(|lua_ctx, (key, count): (mlua::String, i64)| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            match storage.srandmember(db, &key.as_bytes(), count) {
                Ok(members) => {
                    let table = lua_ctx.create_table()?;
                    for (i, member) in members.iter().enumerate() {
                        table.set(i + 1, lua_ctx.create_string(member.as_slice())?)?;
                    }
                    Ok(table)
                }
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create srandmember");

    let sunion_fn = lua
        .create_function(|lua_ctx, keys: mlua::Table| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            let mut key_vec = Vec::new();
            for pair in keys.pairs::<i64, mlua::String>() {
                let (_, key) = pair?;
                key_vec.push(key.as_bytes().to_vec());
            }
            let key_refs: Vec<&[u8]> = key_vec.iter().map(|v| v.as_slice()).collect();
            match storage.sunion(db, &key_refs) {
                Ok(members) => {
                    let table = lua_ctx.create_table()?;
                    for (i, member) in members.iter().enumerate() {
                        table.set(i + 1, lua_ctx.create_string(member.as_slice())?)?;
                    }
                    Ok(table)
                }
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create sunion");

    let sinter_fn = lua
        .create_function(|lua_ctx, keys: mlua::Table| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            let mut key_vec = Vec::new();
            for pair in keys.pairs::<i64, mlua::String>() {
                let (_, key) = pair?;
                key_vec.push(key.as_bytes().to_vec());
            }
            let key_refs: Vec<&[u8]> = key_vec.iter().map(|v| v.as_slice()).collect();
            match storage.sinter(db, &key_refs) {
                Ok(members) => {
                    let table = lua_ctx.create_table()?;
                    for (i, member) in members.iter().enumerate() {
                        table.set(i + 1, lua_ctx.create_string(member.as_slice())?)?;
                    }
                    Ok(table)
                }
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create sinter");

    let sdiff_fn = lua
        .create_function(|lua_ctx, keys: mlua::Table| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            let mut key_vec = Vec::new();
            for pair in keys.pairs::<i64, mlua::String>() {
                let (_, key) = pair?;
                key_vec.push(key.as_bytes().to_vec());
            }
            let key_refs: Vec<&[u8]> = key_vec.iter().map(|v| v.as_slice()).collect();
            match storage.sdiff(db, &key_refs) {
                Ok(members) => {
                    let table = lua_ctx.create_table()?;
                    for (i, member) in members.iter().enumerate() {
                        table.set(i + 1, lua_ctx.create_string(member.as_slice())?)?;
                    }
                    Ok(table)
                }
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create sdiff");

    let sintercard_fn = lua
        .create_function(|lua_ctx, keys: mlua::Table| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            let mut key_vec = Vec::new();
            for pair in keys.pairs::<i64, mlua::String>() {
                let (_, key) = pair?;
                key_vec.push(key.as_bytes().to_vec());
            }
            let key_refs: Vec<&[u8]> = key_vec.iter().map(|v| v.as_slice()).collect();
            match storage.sintercard(db, &key_refs) {
                Ok(count) => Ok(count as i64),
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create sintercard");

    // Hash functions
    let hmget_fn = lua
        .create_function(|lua_ctx, (key, fields): (mlua::String, mlua::Table)| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            let mut field_vec = Vec::new();
            for pair in fields.pairs::<i64, mlua::String>() {
                let (_, field) = pair?;
                field_vec.push(field.as_bytes().to_vec());
            }
            let field_refs: Vec<&[u8]> = field_vec.iter().map(|v| v.as_slice()).collect();

            match storage.hmget(db, &key.as_bytes(), &field_refs) {
                Ok(values) => {
                    let table = lua_ctx.create_table()?;
                    for (i, value) in values.iter().enumerate() {
                        if let Some(v) = value {
                            table.set(i + 1, lua_ctx.create_string(v.as_slice())?)?;
                        } else {
                            table.set(i + 1, mlua::Value::Nil)?;
                        }
                    }
                    Ok(table)
                }
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create hmget");

    let hgetall_fn = lua
        .create_function(|lua_ctx, key: mlua::String| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            match storage.hgetall(db, &key.as_bytes()) {
                Ok(pairs) => {
                    let table = lua_ctx.create_table()?;
                    for (field, value) in pairs {
                        table.set(
                            lua_ctx.create_string(field.as_slice())?,
                            lua_ctx.create_string(value.as_slice())?,
                        )?;
                    }
                    Ok(table)
                }
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create hgetall");

    let hkeys_fn = lua
        .create_function(|lua_ctx, key: mlua::String| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            match storage.hkeys(db, &key.as_bytes()) {
                Ok(keys) => {
                    let table = lua_ctx.create_table()?;
                    for (i, k) in keys.iter().enumerate() {
                        table.set(i + 1, lua_ctx.create_string(k.as_slice())?)?;
                    }
                    Ok(table)
                }
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create hkeys");

    let hvals_fn = lua
        .create_function(|lua_ctx, key: mlua::String| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            match storage.hvals(db, &key.as_bytes()) {
                Ok(values) => {
                    let table = lua_ctx.create_table()?;
                    for (i, v) in values.iter().enumerate() {
                        table.set(i + 1, lua_ctx.create_string(v.as_slice())?)?;
                    }
                    Ok(table)
                }
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create hvals");

    let hlen_fn = lua
        .create_function(|lua_ctx, key: mlua::String| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            match storage.hlen(db, &key.as_bytes()) {
                Ok(len) => Ok(len as i64),
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create hlen");

    let hexists_fn = lua
        .create_function(|lua_ctx, (key, field): (mlua::String, mlua::String)| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            match storage.hexists(db, &key.as_bytes(), &field.as_bytes()) {
                Ok(exists) => Ok(exists),
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create hexists");

    let hfirst_fn = lua
        .create_function(
            |lua_ctx, (key, count, opts): (mlua::String, usize, Option<mlua::Table>)| {
                let (storage, db) = get_tx_ctx(lua_ctx)?;
                match storage.hash_page(db, &key.as_bytes(), count, &lex_range(opts)?, None, false)
                {
                    Ok(entries) => {
                        let table = lua_ctx.create_table()?;
                        for (i, (field, value)) in entries.iter().enumerate() {
                            let item = lua_ctx.create_table()?;
                            item.set(1, lua_ctx.create_string(field.as_slice())?)?;
                            item.set(2, lua_ctx.create_string(value.as_slice())?)?;
                            table.set(i + 1, item)?;
                        }
                        Ok(table)
                    }
                    Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
                }
            },
        )
        .expect("Failed to create hfirst");

    let hlast_fn = lua
        .create_function(
            |lua_ctx, (key, count, opts): (mlua::String, usize, Option<mlua::Table>)| {
                let (storage, db) = get_tx_ctx(lua_ctx)?;
                match storage.hash_page(db, &key.as_bytes(), count, &lex_range(opts)?, None, true) {
                    Ok(entries) => {
                        let table = lua_ctx.create_table()?;
                        for (i, (field, value)) in entries.iter().enumerate() {
                            let item = lua_ctx.create_table()?;
                            item.set(1, lua_ctx.create_string(field.as_slice())?)?;
                            item.set(2, lua_ctx.create_string(value.as_slice())?)?;
                            table.set(i + 1, item)?;
                        }
                        Ok(table)
                    }
                    Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
                }
            },
        )
        .expect("Failed to create hlast");

    let hnext_fn = lua
        .create_function(
            |lua_ctx,
             (key, field, count, opts): (
                mlua::String,
                mlua::String,
                usize,
                Option<mlua::Table>,
            )| {
                let (storage, db) = get_tx_ctx(lua_ctx)?;
                match storage.hash_page(
                    db,
                    &key.as_bytes(),
                    count,
                    &lex_range(opts)?,
                    Some(&field.as_bytes()),
                    false,
                ) {
                    Ok(entries) => {
                        let table = lua_ctx.create_table()?;
                        for (i, (field, value)) in entries.iter().enumerate() {
                            let item = lua_ctx.create_table()?;
                            item.set(1, lua_ctx.create_string(field.as_slice())?)?;
                            item.set(2, lua_ctx.create_string(value.as_slice())?)?;
                            table.set(i + 1, item)?;
                        }
                        Ok(table)
                    }
                    Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
                }
            },
        )
        .expect("Failed to create hnext");

    let hprev_fn = lua
        .create_function(
            |lua_ctx,
             (key, field, count, opts): (
                mlua::String,
                mlua::String,
                usize,
                Option<mlua::Table>,
            )| {
                let (storage, db) = get_tx_ctx(lua_ctx)?;
                match storage.hash_page(
                    db,
                    &key.as_bytes(),
                    count,
                    &lex_range(opts)?,
                    Some(&field.as_bytes()),
                    true,
                ) {
                    Ok(entries) => {
                        let table = lua_ctx.create_table()?;
                        for (i, (field, value)) in entries.iter().enumerate() {
                            let item = lua_ctx.create_table()?;
                            item.set(1, lua_ctx.create_string(field.as_slice())?)?;
                            item.set(2, lua_ctx.create_string(value.as_slice())?)?;
                            table.set(i + 1, item)?;
                        }
                        Ok(table)
                    }
                    Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
                }
            },
        )
        .expect("Failed to create hprev");

    let hstrlen_fn = lua
        .create_function(|lua_ctx, (key, field): (mlua::String, mlua::String)| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            match storage.hstrlen(db, &key.as_bytes(), &field.as_bytes()) {
                Ok(len) => Ok(len as i64),
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create hstrlen");

    let hrandfield_fn = lua
        .create_function(
            |lua_ctx, (key, count, with_values): (mlua::String, i64, bool)| {
                let (storage, db) = get_tx_ctx(lua_ctx)?;
                match storage.hrandfield(db, &key.as_bytes(), count, with_values) {
                    Ok(results) => {
                        let table = lua_ctx.create_table()?;
                        for (i, (field, opt_value)) in results.iter().enumerate() {
                            if with_values {
                                if let Some(value) = opt_value {
                                    let item = lua_ctx.create_table()?;
                                    item.set(1, lua_ctx.create_string(field.as_slice())?)?;
                                    item.set(2, lua_ctx.create_string(value.as_slice())?)?;
                                    table.set(i + 1, item)?;
                                } else {
                                    table.set(i + 1, lua_ctx.create_string(field.as_slice())?)?;
                                }
                            } else {
                                table.set(i + 1, lua_ctx.create_string(field.as_slice())?)?;
                            }
                        }
                        Ok(table)
                    }
                    Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
                }
            },
        )
        .expect("Failed to create hrandfield");

    // Sorted set functions
    let zscore_fn = lua
        .create_function(|lua_ctx, (key, member): (mlua::String, mlua::String)| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            match storage.zscore(db, &key.as_bytes(), &member.as_bytes()) {
                Ok(Some(score)) => Ok(Some(score.into_inner())),
                Ok(None) => Ok(None),
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create zscore");

    let zcard_fn = lua
        .create_function(|lua_ctx, key: mlua::String| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            match storage.zcard(db, &key.as_bytes()) {
                Ok(count) => Ok(count as i64),
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create zcard");

    let zrange_fn = lua
        .create_function(|lua_ctx, (key, start, stop): (mlua::String, i64, i64)| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            match storage.zrange(db, &key.as_bytes(), start, stop) {
                Ok(results) => {
                    let table = lua_ctx.create_table()?;
                    for (i, (score, member)) in results.enumerate() {
                        let item = lua_ctx.create_table()?;
                        item.set(1, lua_ctx.create_string(member.as_slice())?)?;
                        item.set(2, score.into_inner())?;
                        table.set(i + 1, item)?;
                    }
                    Ok(table)
                }
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create zrange");

    let zrangebyscore_fn = lua
        .create_function(|lua_ctx, (key, min, max): (mlua::String, f64, f64)| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            match storage.zrangebyscore(db, &key.as_bytes(), OrderedFloat(min), OrderedFloat(max)) {
                Ok(results) => {
                    let table = lua_ctx.create_table()?;
                    for (i, (score, member)) in results.enumerate() {
                        let item = lua_ctx.create_table()?;
                        item.set(1, lua_ctx.create_string(member.as_slice())?)?;
                        item.set(2, score.into_inner())?;
                        table.set(i + 1, item)?;
                    }
                    Ok(table)
                }
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create zrangebyscore");

    let zrank_fn = lua
        .create_function(|lua_ctx, (key, member): (mlua::String, mlua::String)| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            match storage.zrank(db, &key.as_bytes(), &member.as_bytes()) {
                Ok(Some(rank)) => Ok(Some(rank as i64)),
                Ok(None) => Ok(None),
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create zrank");

    let zrevrank_fn = lua
        .create_function(|lua_ctx, (key, member): (mlua::String, mlua::String)| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            match storage.zrevrank(db, &key.as_bytes(), &member.as_bytes()) {
                Ok(Some(rank)) => Ok(Some(rank as i64)),
                Ok(None) => Ok(None),
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create zrevrank");

    let zcount_fn = lua
        .create_function(|lua_ctx, (key, min, max): (mlua::String, f64, f64)| {
            let (storage, db) = get_tx_ctx(lua_ctx)?;
            match storage.zcount(db, &key.as_bytes(), OrderedFloat(min), OrderedFloat(max)) {
                Ok(count) => Ok(count as i64),
                Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
            }
        })
        .expect("Failed to create zcount");

    let zfirst_fn = lua
        .create_function(
            |lua_ctx, (key, count, opts): (mlua::String, usize, Option<mlua::Table>)| {
                let (storage, db) = get_tx_ctx(lua_ctx)?;
                match storage.zset_page(db, &key.as_bytes(), count, &lex_range(opts)?, None, false)
                {
                    Ok(entries) => {
                        let table = lua_ctx.create_table()?;
                        for (i, (score, member)) in entries.iter().enumerate() {
                            let item = lua_ctx.create_table()?;
                            item.set(1, score.into_inner())?;
                            item.set(2, lua_ctx.create_string(member.as_slice())?)?;
                            table.set(i + 1, item)?;
                        }
                        Ok(table)
                    }
                    Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
                }
            },
        )
        .expect("Failed to create zfirst");

    let zlast_fn = lua
        .create_function(
            |lua_ctx, (key, count, opts): (mlua::String, usize, Option<mlua::Table>)| {
                let (storage, db) = get_tx_ctx(lua_ctx)?;
                match storage.zset_page(db, &key.as_bytes(), count, &lex_range(opts)?, None, true) {
                    Ok(entries) => {
                        let table = lua_ctx.create_table()?;
                        for (i, (score, member)) in entries.iter().enumerate() {
                            let item = lua_ctx.create_table()?;
                            item.set(1, score.into_inner())?;
                            item.set(2, lua_ctx.create_string(member.as_slice())?)?;
                            table.set(i + 1, item)?;
                        }
                        Ok(table)
                    }
                    Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
                }
            },
        )
        .expect("Failed to create zlast");

    let znext_fn = lua
        .create_function(
            |lua_ctx,
             (key, member, count, opts): (
                mlua::String,
                mlua::String,
                usize,
                Option<mlua::Table>,
            )| {
                let (storage, db) = get_tx_ctx(lua_ctx)?;
                match storage.zset_page(
                    db,
                    &key.as_bytes(),
                    count,
                    &lex_range(opts)?,
                    Some(&member.as_bytes()),
                    false,
                ) {
                    Ok(entries) => {
                        let table = lua_ctx.create_table()?;
                        for (i, (score, member)) in entries.iter().enumerate() {
                            let item = lua_ctx.create_table()?;
                            item.set(1, score.into_inner())?;
                            item.set(2, lua_ctx.create_string(member.as_slice())?)?;
                            table.set(i + 1, item)?;
                        }
                        Ok(table)
                    }
                    Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
                }
            },
        )
        .expect("Failed to create znext");

    let zprev_fn = lua
        .create_function(
            |lua_ctx,
             (key, member, count, opts): (
                mlua::String,
                mlua::String,
                usize,
                Option<mlua::Table>,
            )| {
                let (storage, db) = get_tx_ctx(lua_ctx)?;
                match storage.zset_page(
                    db,
                    &key.as_bytes(),
                    count,
                    &lex_range(opts)?,
                    Some(&member.as_bytes()),
                    true,
                ) {
                    Ok(entries) => {
                        let table = lua_ctx.create_table()?;
                        for (i, (score, member)) in entries.iter().enumerate() {
                            let item = lua_ctx.create_table()?;
                            item.set(1, score.into_inner())?;
                            item.set(2, lua_ctx.create_string(member.as_slice())?)?;
                            table.set(i + 1, item)?;
                        }
                        Ok(table)
                    }
                    Err(e) => Err(mlua::Error::RuntimeError(e.to_string())),
                }
            },
        )
        .expect("Failed to create zprev");

    // Create the ts table once with all functions
    let ts_table = lua.create_table().expect("Failed to create ts table");

    // String functions
    ts_table.set("get", get_fn).expect("Failed to set get");

    // Key functions
    ts_table
        .set("first", first_fn)
        .expect("Failed to set first");
    ts_table.set("last", last_fn).expect("Failed to set last");
    ts_table.set("prev", prev_fn).expect("Failed to set prev");

    // List functions
    ts_table.set("llen", llen_fn).expect("Failed to set llen");
    ts_table
        .set("lrange", lrange_fn)
        .expect("Failed to set lrange");

    // Set functions
    ts_table
        .set("smembers", smembers_fn)
        .expect("Failed to set smembers");
    ts_table
        .set("sismember", sismember_fn)
        .expect("Failed to set sismember");
    ts_table
        .set("scard", scard_fn)
        .expect("Failed to set scard");
    ts_table
        .set("sfirst", sfirst_fn)
        .expect("Failed to set sfirst");
    ts_table
        .set("slast", slast_fn)
        .expect("Failed to set slast");
    ts_table
        .set("snext", snext_fn)
        .expect("Failed to set snext");
    ts_table
        .set("sprev", sprev_fn)
        .expect("Failed to set sprev");
    ts_table
        .set("smismember", smismember_fn)
        .expect("Failed to set smismember");
    ts_table
        .set("srandmember", srandmember_fn)
        .expect("Failed to set srandmember");
    ts_table
        .set("sunion", sunion_fn)
        .expect("Failed to set sunion");
    ts_table
        .set("sinter", sinter_fn)
        .expect("Failed to set sinter");
    ts_table
        .set("sdiff", sdiff_fn)
        .expect("Failed to set sdiff");
    ts_table
        .set("sintercard", sintercard_fn)
        .expect("Failed to set sintercard");

    // Hash functions
    ts_table.set("hget", hget_fn).expect("Failed to set hget");
    ts_table
        .set("hmget", hmget_fn)
        .expect("Failed to set hmget");
    ts_table
        .set("hgetall", hgetall_fn)
        .expect("Failed to set hgetall");
    ts_table
        .set("hkeys", hkeys_fn)
        .expect("Failed to set hkeys");
    ts_table
        .set("hvals", hvals_fn)
        .expect("Failed to set hvals");
    ts_table.set("hlen", hlen_fn).expect("Failed to set hlen");
    ts_table
        .set("hexists", hexists_fn)
        .expect("Failed to set hexists");
    ts_table
        .set("hfirst", hfirst_fn)
        .expect("Failed to set hfirst");
    ts_table
        .set("hlast", hlast_fn)
        .expect("Failed to set hlast");
    ts_table
        .set("hnext", hnext_fn)
        .expect("Failed to set hnext");
    ts_table
        .set("hprev", hprev_fn)
        .expect("Failed to set hprev");
    ts_table
        .set("hstrlen", hstrlen_fn)
        .expect("Failed to set hstrlen");
    ts_table
        .set("hrandfield", hrandfield_fn)
        .expect("Failed to set hrandfield");

    // Sorted set functions
    ts_table
        .set("zscore", zscore_fn)
        .expect("Failed to set zscore");
    ts_table
        .set("zcard", zcard_fn)
        .expect("Failed to set zcard");
    ts_table
        .set("zrange", zrange_fn)
        .expect("Failed to set zrange");
    ts_table
        .set("zrangebyscore", zrangebyscore_fn)
        .expect("Failed to set zrangebyscore");
    ts_table
        .set("zrank", zrank_fn)
        .expect("Failed to set zrank");
    ts_table
        .set("zrevrank", zrevrank_fn)
        .expect("Failed to set zrevrank");
    ts_table
        .set("zcount", zcount_fn)
        .expect("Failed to set zcount");
    ts_table
        .set("zfirst", zfirst_fn)
        .expect("Failed to set zfirst");
    ts_table
        .set("zlast", zlast_fn)
        .expect("Failed to set zlast");
    ts_table
        .set("znext", znext_fn)
        .expect("Failed to set znext");
    ts_table
        .set("zprev", zprev_fn)
        .expect("Failed to set zprev");

    register_writes(lua, &ts_table).expect("Failed to register writes");
    Ok((ts_table, next_fn))
}
