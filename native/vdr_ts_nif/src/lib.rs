#[cfg(feature = "rocksdb")]
mod rocks;
use matcher::lua::Backend;
mod atoms;
mod handle;
mod matcher;
mod mutations;
mod read_commands;
mod sharded;
mod staging;
mod standalone;
mod storage;
mod write_commands;

// for Encoder trait (.encode())
use rustler::Encoder;
use sharded::ShardedRwLock;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Mutex;

use storage::StorageInner;

pub struct TStorage {
    staging: staging::Staging,
    data: ShardedRwLock<StorageInner>,
    lua: Mutex<mlua::Lua>,
}

#[rustler::resource_impl(register = false)]
impl rustler::Resource for TStorage {
    fn destructor(self, env: rustler::Env<'_>) {
        self.staging.close(env);
    }
}

struct CompiledScript {
    cached: Mutex<(mlua::WeakLua, mlua::Function)>,
    bytecode: Vec<u8>,
}

#[rustler::resource_impl(register = false)]
impl rustler::Resource for CompiledScript {}

#[derive(Default)]
struct RadixNode {
    watchers: BTreeSet<i64>,
    children: BTreeMap<u8, RadixNode>,
}

impl RadixNode {
    fn insert(&mut self, prefix: &[u8], idx: i64) {
        let mut node = self;

        for byte in prefix {
            node = node.children.entry(*byte).or_default();
        }

        node.watchers.insert(idx);
    }

    fn delete(&mut self, prefix: &[u8], idx: i64) -> bool {
        self.delete_at(prefix, idx, 0);
        self.is_empty()
    }

    fn delete_at(&mut self, prefix: &[u8], idx: i64, offset: usize) -> bool {
        if offset == prefix.len() {
            self.watchers.remove(&idx);
        } else if let Some(child) = self.children.get_mut(&prefix[offset]) {
            if child.delete_at(prefix, idx, offset + 1) {
                self.children.remove(&prefix[offset]);
            }
        }

        self.is_empty()
    }

    fn lookup(&self, key: &[u8], out: &mut BTreeSet<i64>) {
        out.extend(self.watchers.iter().copied());

        let mut node = self;

        for byte in key {
            match node.children.get(byte) {
                Some(child) => {
                    node = child;
                    out.extend(node.watchers.iter().copied());
                }
                None => break,
            }
        }
    }

    fn is_empty(&self) -> bool {
        self.watchers.is_empty() && self.children.is_empty()
    }
}

pub struct PrefixWatchTree {
    roots: Mutex<HashMap<u64, RadixNode>>,
}

#[rustler::resource_impl(register = false)]
impl rustler::Resource for PrefixWatchTree {}

#[rustler::nif]
fn create_storage(env: rustler::Env, instructions: u64, memory: usize) -> rustler::Term {
    rustler::ResourceArc::new(TStorage {
        staging: staging::Staging::default(),
        data: ShardedRwLock::new(StorageInner::new(instructions)),
        lua: Mutex::new(storage::lua::new_lua(memory)),
    })
    .encode(env)
}

#[rustler::nif(name = "watch_prefix_tree_create")]
fn watch_prefix_tree_create() -> rustler::ResourceArc<PrefixWatchTree> {
    rustler::ResourceArc::new(PrefixWatchTree {
        roots: Mutex::new(HashMap::new()),
    })
}

#[rustler::nif(name = "watch_prefix_tree_insert")]
fn watch_prefix_tree_insert(
    tree: rustler::ResourceArc<PrefixWatchTree>,
    db: u64,
    prefix: rustler::Binary,
    idx: i64,
) -> rustler::Atom {
    let mut roots = tree.roots.lock().unwrap();
    roots.entry(db).or_default().insert(prefix.as_slice(), idx);

    atoms::ok()
}

#[rustler::nif(name = "watch_prefix_tree_delete")]
fn watch_prefix_tree_delete(
    tree: rustler::ResourceArc<PrefixWatchTree>,
    db: u64,
    prefix: rustler::Binary,
    idx: i64,
) -> rustler::Atom {
    let mut roots = tree.roots.lock().unwrap();

    if let Some(root) = roots.get_mut(&db) {
        if root.delete(prefix.as_slice(), idx) {
            roots.remove(&db);
        }
    }

    atoms::ok()
}

#[rustler::nif(name = "watch_prefix_tree_lookup")]
fn watch_prefix_tree_lookup(
    tree: rustler::ResourceArc<PrefixWatchTree>,
    db: u64,
    key: rustler::Binary,
) -> Vec<i64> {
    let roots = tree.roots.lock().unwrap();
    let mut result = BTreeSet::new();

    if let Some(root) = roots.get(&db) {
        root.lookup(key.as_slice(), &mut result);
    }

    result.into_iter().collect()
}

#[rustler::nif(name = "destroy_memory", schedule = "DirtyCpu")]
fn destroy_storage<'a>(
    env: rustler::Env<'a>,
    storage: rustler::ResourceArc<TStorage>,
) -> rustler::Term<'a> {
    // Lock the storage
    let mut inner = storage.data.write();

    // Clear all entries using encapsulated method
    inner.clear();

    // Return :ok
    atoms::ok().encode(env)
}

// Batch write command execution NIF
// Executes multiple write commands under a single write lock
#[rustler::nif(name = "tx_memory", schedule = "DirtyCpu")]
fn execute_write_commands<'a>(
    env: rustler::Env<'a>,
    storage: rustler::ResourceArc<TStorage>,
    commands: Vec<rustler::Term<'a>>,
    fail_closed: bool,
) -> rustler::Term<'a> {
    // Lock the storage once for all commands
    let mut inner = storage.data.write();

    let mut results = Vec::with_capacity(commands.len());

    // Execute each command
    for cmd_term in commands {
        let result = write_commands::execute(&mut inner, cmd_term);
        if fail_closed && result.is_err() {
            inner.diverged = true;
        }
        results.push(result);
    }

    drop(inner);
    results.encode(env)
}

// Batch read command execution NIF
// Executes multiple read-only commands under a single read lock
#[rustler::nif(name = "read_tx_commands")]
fn execute_read_commands<'a>(
    env: rustler::Env<'a>,
    source: handle::Source,
    db: u64,
    commands: rustler::types::list::ListIterator<'a>,
) -> rustler::Term<'a> {
    read_commands(env, source, db, commands, false)
}

#[rustler::nif(schedule = "DirtyCpu")]
fn read_tx_wait<'a>(
    env: rustler::Env<'a>,
    source: handle::Source,
    db: u64,
    commands: rustler::types::list::ListIterator<'a>,
) -> rustler::Term<'a> {
    read_commands(env, source, db, commands, true)
}

fn read_commands<'a>(
    env: rustler::Env<'a>,
    source: handle::Source,
    db: u64,
    commands: rustler::types::list::ListIterator<'a>,
    wait: bool,
) -> rustler::Term<'a> {
    source.read(env, wait, |inner| {
        let database = inner.read_db(db);
        let mut results = read_commands::Results::new();
        for cmd in commands {
            results.push(read_commands::execute(env, inner, db, database, cmd));
        }
        (atoms::ok(), read_commands::list(env, &results)).encode(env)
    })
}

#[rustler::nif(name = "lua_load_memory", schedule = "DirtyCpu")]
fn lua_load<'a>(
    env: rustler::Env<'a>,
    source: handle::Source,
    script: rustler::Binary,
) -> rustler::Term<'a> {
    source.with_storage(env, |storage| {
        let lua = storage.lua.lock().unwrap_or_else(|e| e.into_inner());

        compile_script(env, &lua, script)
    })
}

fn compile_script<'a>(
    env: rustler::Env<'a>,
    lua: &mlua::Lua,
    script: rustler::Binary,
) -> rustler::Term<'a> {
    match source_function(lua, script.as_slice()) {
        Ok(function) => (
            atoms::ok(),
            rustler::ResourceArc::new(CompiledScript {
                bytecode: function.dump(false),
                cached: Mutex::new((lua.weak(), function)),
            }),
        )
            .encode(env),
        Err(e) => (atoms::error(), e.to_string()).encode(env),
    }
}

// Helper to convert Lua tables to Elixir terms
fn lua_table_to_term<'a>(
    env: rustler::Env<'a>,
    table: &mlua::Table,
    depth: usize,
    remaining: &mut usize,
) -> Result<rustler::Term<'a>, String> {
    // Check if it's a list (sequential integer keys starting from 1)
    let len = table.raw_len();

    if len == 0
        && table.is_empty()
        && table.metatable().is_some_and(|meta| {
            matches!(
                meta.raw_get::<mlua::Value>("__vdr_array"),
                Ok(mlua::Value::Boolean(true))
            )
        })
    {
        return Ok(rustler::Term::list_new_empty(env));
    }

    if len > 0 {
        // Try to read as array (1-indexed)
        let mut is_array = true;
        for i in 1..=len {
            if matches!(
                table.raw_get(i).map_err(|e| e.to_string())?,
                mlua::Value::Nil
            ) {
                is_array = false;
                break;
            }
        }

        if is_array {
            // Convert to Elixir list
            let mut list_items = Vec::new();
            for i in 1..=len {
                let value = table.raw_get(i).map_err(|e| e.to_string())?;
                list_items.push(lua_value_to_term(env, value, depth + 1, remaining)?);
            }
            return Ok(list_items.encode(env));
        }
    }

    // Convert to Elixir map
    let mut map = rustler::types::map::map_new(env);
    for pair in table.pairs::<mlua::Value, mlua::Value>() {
        let (k, v) = pair.map_err(|e| e.to_string())?;
        let key_term = lua_value_to_term(env, k, depth + 1, remaining)?;
        let val_term = lua_value_to_term(env, v, depth + 1, remaining)?;
        map = map
            .map_put(key_term, val_term)
            .map_err(|e| format!("{:?}", e))?;
    }

    Ok(map)
}

// Helper to convert Lua values to Elixir terms
fn lua_value_to_term<'a>(
    env: rustler::Env<'a>,
    value: mlua::Value,
    depth: usize,
    remaining: &mut usize,
) -> Result<rustler::Term<'a>, String> {
    if depth > 64 || *remaining == 0 {
        return Err("Lua result exceeds conversion limit".into());
    }
    *remaining -= 1;
    match value {
        mlua::Value::Nil => Ok(atoms::nil().encode(env)),
        v if v.is_null() => Ok(atoms::nil().encode(env)),
        mlua::Value::Boolean(b) => Ok(b.encode(env)),
        mlua::Value::Integer(i) => Ok(i.encode(env)),
        mlua::Value::Number(n) => Ok(read_commands::encode_score(env, n)),
        mlua::Value::String(s) => {
            let bytes = s.as_bytes();
            let mut binary = rustler::types::OwnedBinary::new(bytes.len()).unwrap();
            binary.as_mut_slice().copy_from_slice(&bytes);
            Ok(binary.release(env).encode(env))
        }
        mlua::Value::Table(t) => lua_table_to_term(env, &t, depth, remaining),
        _ => Err("Unsupported Lua type".to_string()),
    }
}

#[rustler::nif(name = "read_tx_lua", schedule = "DirtyCpu")]
fn execute_tx_lua<'a>(
    env: rustler::Env<'a>,
    source: handle::Source,
    db: u64,
    script: rustler::Term<'a>,
) -> rustler::Term<'a> {
    source.with_storage(env, |storage| {
        let lua = storage.lua.lock().unwrap_or_else(|e| e.into_inner());
        let inner = storage.data.read();
        if inner.diverged {
            return (atoms::error(), atoms::diverged()).encode(env);
        }
        let result = inner.tx(db, &lua, |lua| run_script(lua, script));
        drop(inner);
        lua_result(env, result)
    })
}

fn run_script(lua: &mlua::Lua, script: rustler::Term) -> mlua::Result<mlua::Value> {
    script_function(lua, script)?.call(())
}

// Match Lua's eval semantics for both source scripts and cached functions.
fn source_function(lua: &mlua::Lua, source: &[u8]) -> mlua::Result<mlua::Function> {
    let compile = |bytes: &[u8]| {
        lua.load(bytes)
            .set_mode(mlua::ChunkMode::Text)
            .into_function()
    };
    compile(&[b"return ".as_slice(), source].concat()).or_else(|_| compile(source))
}

fn script_function(lua: &mlua::Lua, script: rustler::Term) -> mlua::Result<mlua::Function> {
    if script.is_binary() {
        let source = script.decode::<rustler::Binary>().unwrap();
        source_function(lua, source.as_slice())
    } else if let Ok(compiled) = script.decode::<rustler::ResourceArc<CompiledScript>>() {
        let mut cached = compiled.cached.lock().unwrap_or_else(|e| e.into_inner());
        if cached.0 != lua.weak() {
            let function = lua
                .load(&compiled.bytecode)
                .set_mode(mlua::ChunkMode::Binary)
                .into_function()?;
            *cached = (lua.weak(), function);
        }
        Ok(cached.1.clone())
    } else {
        Err(mlua::Error::runtime("invalid compiled script"))
    }
}

fn lua_result<'a>(env: rustler::Env<'a>, result: Result<mlua::Value, String>) -> rustler::Term<'a> {
    match result {
        Ok(lua_value) => match lua_value_to_term(env, lua_value, 0, &mut 1_000_000) {
            Ok(term) => (atoms::ok(), term).encode(env),
            Err(e) => (atoms::error(), e).encode(env),
        },
        Err(e) => (atoms::error(), e).encode(env),
    }
}

rustler::init!("Elixir.Vdr.TS", load = load_nif);

fn load_nif(env: rustler::Env, _: rustler::Term) -> bool {
    env.register::<TStorage>().is_ok()
        && env.register::<staging::Ticket>().is_ok()
        && handle::register(env)
        && env.register::<read_commands::LargeBinary>().is_ok()
        && env.register::<PrefixWatchTree>().is_ok()
        && env.register::<CompiledScript>().is_ok()
        && env.register::<matcher::CompiledScan>().is_ok()
}
