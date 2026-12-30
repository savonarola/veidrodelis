use super::*;
use crate::storage::lua::get_tx_ctx;
use mlua::{Error, Lua, MultiValue, Result, Table, UserData, Value};
use ordered_float::OrderedFloat;
use std::ops::Bound::Excluded;
use std::sync::Arc;

impl From<ScanError> for Error {
    fn from(error: ScanError) -> Self {
        Error::runtime(match error {
            ScanError::InvalidTuple => "invalid packed tuple",
            ScanError::WrongType => {
                "WRONGTYPE: Operation against a key holding the wrong kind of value"
            }
        })
    }
}

struct Rows<'a> {
    lua: &'a Lua,
    table: Table,
    count: usize,
}

impl Output for Rows<'_> {
    type Value = Value;
    type Error = Error;

    fn binary(&self, bytes: &[u8]) -> Result<Value> {
        Ok(Value::String(self.lua.create_string(bytes)?))
    }
    fn scalar(&self, value: &Scalar) -> Result<Value> {
        let (key, payload) = match value {
            Scalar::Null => return Ok(Value::NULL),
            Scalar::Bool(b) => return Ok(Value::Boolean(*b)),
            Scalar::Integer(n) if n.unsigned_abs() < (1 << 53) => {
                return Ok(Value::Integer(*n));
            }
            Scalar::Integer(n) => ("integer", self.binary(n.to_string().as_bytes())?),
            Scalar::BigInteger(n) => ("integer", self.binary(n.to_string().as_bytes())?),
            Scalar::Utf8(s) => ("utf8", self.binary(s.as_bytes())?),
            Scalar::F32(bits) => ("f32", Value::Number(f32::from_bits(*bits) as f64)),
            Scalar::F64(bits) => ("f64", Value::Number(f64::from_bits(*bits))),
            Scalar::Uuid(b) => ("uuid", self.binary(b)?),
            Scalar::Versionstamp(b) => ("versionstamp", self.binary(b)?),
        };
        let tag = self.lua.create_table()?;
        tag.raw_set(key, payload)?;
        Ok(Value::Table(tag))
    }
    fn score(&self, score: Score) -> Value {
        Value::Number(score.into_inner())
    }
    fn tuple(&self, items: &[Value]) -> Result<Value> {
        let t = self.lua.create_sequence_from(items.iter())?;
        if items.is_empty() {
            mark_empty(self.lua, &t)?;
        }
        Ok(Value::Table(t))
    }
    fn bindings(&self, items: &[Value]) -> Result<Value> {
        self.tuple(items)
    }
    fn push(&mut self, value: Value) -> Result<()> {
        self.count += 1;
        self.table.raw_set(self.count, value)
    }
}

// Empty Lua tables normally return as maps. Preserve the array type for scan
// results, empty bindings and empty tuples without changing ordinary tables.
fn mark_empty(lua: &Lua, table: &Table) -> Result<()> {
    let meta = lua.create_table()?;
    meta.raw_set("__vdr_array", true)?;
    meta.raw_set("__metatable", false)?;
    table.set_metatable(Some(meta))
}

struct Variable(Option<usize>);
impl UserData for Variable {}

struct Cursor {
    key: Option<mlua::String>,
    plan: Arc<Plan<'static>>,
    position: Position,
}
impl UserData for Cursor {}

fn index(v: &Value) -> Result<usize> {
    match v {
        Value::Integer(i) if *i >= 0 => Ok(*i as usize),
        Value::Number(n) if *n >= 0.0 && n.fract() == 0.0 && *n < usize::MAX as f64 => {
            Ok(*n as usize)
        }
        _ => Err(Error::runtime("expected a non-negative integer")),
    }
}

fn positive(v: &Value) -> Result<usize> {
    match index(v)? {
        0 => Err(Error::runtime("expected a positive limit")),
        n => Ok(n),
    }
}

fn score(v: &Value) -> Result<Score> {
    Ok(OrderedFloat(match v {
        Value::Integer(i) => *i as f64,
        Value::Number(n) => *n,
        _ => return Err(Error::runtime("expected a numeric score")),
    }))
}

fn option(v: &Value) -> Result<String> {
    v.as_string()
        .and_then(|s| s.to_str().ok())
        .map(|s| s.to_string())
        .ok_or_else(|| Error::runtime("expected a string option"))
}

fn array(table: &Table) -> Result<usize> {
    let len = table.raw_len();
    let mut count = 0;
    table.for_each::<Value, Value>(|k, _| {
        if !(1..=len).contains(&index(&k)?) {
            return Err(Error::runtime("expected a dense array"));
        }
        count += 1;
        Ok(())
    })?;
    if count != len {
        return Err(Error::runtime("expected a dense array"));
    }
    Ok(len)
}

fn pair(value: &Value) -> Result<(Value, Value)> {
    if let Value::Table(t) = value {
        if array(t)? == 2 {
            return Ok((t.raw_get(1)?, t.raw_get(2)?));
        }
    }
    Err(Error::runtime("expected a two-element array"))
}

fn packed(v: &Value) -> Result<bool> {
    match option(v)?.as_str() {
        "binary" => Ok(false),
        "tuple" => Ok(true),
        _ => Err(Error::runtime("expected binary or tuple encoding")),
    }
}

fn encoding(kind: Kind, v: &Value) -> Result<(bool, bool)> {
    if v.is_nil() || v.as_string().is_some_and(|s| s == "binary") {
        Ok((false, false))
    } else if matches!(kind, Kind::Hash) {
        let (field, value) = pair(v)?;
        Ok((packed(&field)?, packed(&value)?))
    } else {
        Ok((packed(v)?, false))
    }
}

// Bound expanded input as a Lua table may include itself or share the same
// large subtable at many positions.
fn charge(budget: &mut usize, bytes: usize) -> Result<()> {
    *budget = budget
        .checked_sub(bytes)
        .ok_or_else(|| Error::runtime("tuple exceeds Lua memory limit"))?;
    Ok(())
}

fn badarg() -> Error {
    Error::runtime("badarg: invalid tuple value")
}

// A keyed table denotes one scalar. Dense arrays always denote nested tuples.
fn scalar(value: &Value, budget: &mut usize) -> Result<Option<Scalar>> {
    let result = match value {
        v if v.is_null() => Scalar::Null,
        Value::Boolean(b) => Scalar::Bool(*b),
        Value::Integer(i) if i.unsigned_abs() < (1 << 53) => Scalar::Integer(*i),
        Value::Number(n) if n.fract() == 0.0 && n.abs() < (1u64 << 53) as f64 => {
            Scalar::Integer(*n as i64)
        }
        Value::Table(t) if t.raw_len() == 0 && !t.is_empty() => {
            let mut fields = t.pairs::<Value, Value>();
            let (key, payload) = fields.next().ok_or_else(badarg)??;
            if fields.next().is_some() {
                return Err(badarg());
            }
            let name = option(&key).map_err(|_| badarg())?;
            if name == "f32" || name == "f64" {
                let n = score(&payload).map_err(|_| badarg())?.into_inner();
                Scalar::float(n, name == "f32").map_err(|_| badarg())?
            } else {
                let bytes = payload.as_string().ok_or_else(badarg)?.as_bytes();
                charge(budget, bytes.len())?;
                match name.as_str() {
                    "utf8" => Scalar::Utf8(
                        std::str::from_utf8(&bytes)
                            .map_err(|_| badarg())?
                            .to_owned(),
                    ),
                    "uuid" => Scalar::Uuid(bytes.as_ref().try_into().map_err(|_| badarg())?),
                    "versionstamp" => {
                        Scalar::Versionstamp(bytes.as_ref().try_into().map_err(|_| badarg())?)
                    }
                    "integer" => Scalar::decimal(&bytes).map_err(|_| badarg())?,
                    _ => return Err(badarg()),
                }
            }
        }
        Value::Table(_) | Value::String(_) => return Ok(None),
        _ => return Err(badarg()),
    };
    Ok(Some(result))
}

fn pack(value: &Value, out: &mut Vec<u8>, depth: usize, budget: &mut usize) -> Result<()> {
    if depth > 64 {
        return Err(badarg());
    }
    let Value::Table(t) = value else {
        return Err(badarg());
    };
    for i in 1..=array(t).map_err(|_| badarg())? {
        let value = t.raw_get::<Value>(i)?;
        if let Some(s) = scalar(&value, budget)? {
            let start = out.len();
            s.pack(out, depth != 0).map_err(|_| badarg())?;
            charge(budget, out.len() - start)?;
            continue;
        }
        match value {
            Value::String(s) => {
                charge(budget, s.as_bytes().len() + 3)?;
                pack_field(out, &s.as_bytes());
            }
            child @ Value::Table(_) => {
                charge(budget, 2)?;
                out.push(vdr_tuple::OPEN);
                pack(&child, out, depth + 1, budget)?;
                out.push(vdr_tuple::CLOSE);
            }
            _ => return Err(badarg()),
        }
    }
    Ok(())
}

fn encode(v: &Value, tuple: bool, mut budget: usize) -> Result<Vec<u8>> {
    if tuple {
        let mut bytes = Vec::new();
        pack(v, &mut bytes, 0, &mut budget)?;
        Ok(bytes)
    } else {
        v.as_string()
            .map(|s| s.as_bytes().to_vec())
            .ok_or_else(|| Error::runtime("expected a binary string"))
    }
}

enum Column {
    Data(bool),
    Element,
    Score,
    Pair(bool, Option<bool>),
}

fn compile(
    v: Value,
    ty: Column,
    ops: &mut Vec<Op<'static>>,
    depth: usize,
    budget: &mut usize,
) -> Result<()> {
    if depth > 64 {
        return Err(Error::runtime("pattern exceeds nesting limit"));
    }
    charge(budget, 2 * std::mem::size_of::<Op>())?;
    if let Value::UserData(marker) = &v {
        ops.push(match marker.borrow::<Variable>()?.0 {
            None => Op::Any,
            Some(id) => Op::Bind(id),
        });
        return Ok(());
    }
    if matches!(ty, Column::Element) {
        if let Some(value) = scalar(&v, budget)? {
            ops.push(Op::Scalar(value));
            return Ok(());
        }
    }
    match (ty, v) {
        (Column::Pair(key, value), row) => {
            let (a, b) = pair(&row)?;
            ops.push(Op::Open);
            compile(a, Column::Data(key), ops, depth + 1, budget)?;
            compile(
                b,
                value.map_or(Column::Score, Column::Data),
                ops,
                depth + 1,
                budget,
            )?;
            ops.push(Op::Close);
        }
        (Column::Score, v) => ops.push(Op::Score(score(&v)?)),
        (Column::Data(false) | Column::Element, Value::String(s)) => {
            charge(budget, s.as_bytes().len())?;
            ops.push(Op::Binary(Cow::Owned(s.as_bytes().to_vec())));
        }
        (Column::Data(true) | Column::Element, Value::Table(t)) => {
            ops.push(Op::Open);
            for i in 1..=array(&t)? {
                compile(t.raw_get(i)?, Column::Element, ops, depth + 1, budget)?;
            }
            ops.push(Op::Close);
        }
        _ => return Err(Error::runtime("pattern does not match encoding")),
    }
    Ok(())
}

fn cursor(kind: Kind, key: Option<mlua::String>, opts: Table, mut budget: usize) -> Result<Cursor> {
    let mut selector = None;
    opts.for_each::<Value, Value>(|k, v| {
        let name = option(&k)?;
        match name.as_str() {
            "direction" | "encoding" => (),
            "order_by" | "min_score" | "max_score" if matches!(kind, Kind::Zset) => (),
            "prefix" | "from" | "match" | "match_object" => {
                if selector.is_some() {
                    return Err(Error::runtime("scan filters are mutually exclusive"));
                }
                selector = Some((name, v));
            }
            _ => return Err(Error::runtime(format!("unknown scan option {name}"))),
        }
        Ok(())
    })?;
    let (packed, packed_value) = encoding(kind, &opts.raw_get("encoding")?)?;
    let reverse = match opts.raw_get::<Value>("direction")? {
        Value::Nil => false,
        v => match option(&v)?.as_str() {
            "asc" => false,
            "desc" => true,
            _ => return Err(Error::runtime("expected asc or desc")),
        },
    };
    let by_score = match opts.raw_get::<Value>("order_by")? {
        Value::Nil => false,
        v => match option(&v)?.as_str() {
            "member" => false,
            "score" => true,
            _ => return Err(Error::runtime("expected member or score")),
        },
    };
    let bound = |name| -> Result<Option<Score>> {
        match opts.raw_get::<Value>(name)? {
            Value::Nil => Ok(None),
            v if by_score => Ok(Some(score(&v)?)),
            _ => Err(Error::runtime("score bounds require order_by = 'score'")),
        }
    };
    let min = bound("min_score")?;
    let max = bound("max_score")?;
    let mut from = None;
    let mut position = Position::Start;
    let mut pattern = Pattern::new(vec![Op::Any]);
    let mut object = true;
    let mut filter = false;
    if let Some((name, v)) = selector {
        match name.as_str() {
            "prefix" => {
                if matches!(kind, Kind::List) {
                    return Err(Error::runtime("list scans do not support prefixes"));
                }
                let prefix = encode(&v, packed, budget)?;
                pattern.range = if packed {
                    tuple_prefix(prefix)
                } else {
                    LexRange::prefix(&prefix)
                };
            }
            "from" => {
                let (mode, start) = pair(&v)?;
                let inclusive = match option(&mode)?.as_str() {
                    "inclusive" => true,
                    "exclusive" => false,
                    _ => return Err(Error::runtime("expected inclusive or exclusive")),
                };
                if by_score {
                    from = Some((score(&start)?, inclusive));
                } else if matches!(kind, Kind::List) {
                    let i = index(&start)?;
                    position = if inclusive {
                        Position::Index(i)
                    } else if reverse {
                        i.checked_sub(1).map_or(Position::Done, Position::Index)
                    } else {
                        Position::Index(i.saturating_add(1))
                    };
                } else {
                    let key = Bytes::new(&encode(&start, packed, budget)?);
                    let bound = if inclusive {
                        Included(key)
                    } else {
                        Excluded(key)
                    };
                    if reverse {
                        pattern.range.max = bound;
                    } else {
                        pattern.range.min = bound;
                    }
                }
            }
            _ => {
                object = name == "match_object";
                filter = true;
                let ty = match kind {
                    Kind::Hash => Column::Pair(packed, Some(packed_value)),
                    Kind::Zset => Column::Pair(packed, None),
                    _ => Column::Data(packed),
                };
                let mut ops = Vec::new();
                compile(v, ty, &mut ops, 0, &mut budget)?;
                pattern = Pattern::new(ops);
                pattern.prepare(kind, packed, object);
            }
        }
    }
    let plan = Arc::new(Plan {
        kind,
        pattern,
        packed,
        packed_value,
        object,
        reverse,
        scores: by_score.then_some((min, max, from)),
        filter,
    });
    Ok(Cursor {
        key,
        plan,
        position,
    })
}

#[derive(Clone, Copy)]
pub struct ScanWindow<'a> {
    key: Option<&'a [u8]>,
    #[cfg(feature = "rocksdb")]
    plan: &'a Plan<'a>,
    position: &'a Position,
}

#[cfg(feature = "rocksdb")]
impl ScanWindow<'_> {
    pub fn encode<'a>(&self, env: Env<'a>) -> Term<'a> {
        let key = self.key.map(|bytes| {
            let mut k = NewBinary::new(env, bytes.len());
            k.as_mut_slice().copy_from_slice(bytes);
            Binary::from(k).encode(env)
        });
        window(env, key, self.plan, self.position)
    }
}

pub trait Backend: 'static {
    fn commands(lua: &Lua) -> Result<(Table, mlua::Function)>;

    fn page<T>(
        lua: &Lua,
        window: ScanWindow,
        read: impl FnOnce(ScanSource, usize) -> Result<T>,
    ) -> Result<T>;
}

impl Backend for StorageInner {
    fn commands(lua: &Lua) -> Result<(Table, mlua::Function)> {
        crate::storage::lua::memory_commands(lua)
    }

    fn page<T>(
        lua: &Lua,
        _: ScanWindow,
        read: impl FnOnce(ScanSource, usize) -> Result<T>,
    ) -> Result<T> {
        let (storage, db) = get_tx_ctx(lua)?;
        read(ScanSource::Memory(storage, db), usize::MAX)
    }
}

fn read<B: Backend>(
    lua: &Lua,
    value: Value,
    limit: usize,
    batch: usize,
) -> Result<(Table, Option<Cursor>)> {
    let out = Rows {
        lua,
        table: lua.create_table()?,
        count: 0,
    };
    if value.is_nil() {
        mark_empty(lua, &out.table)?;
        return Ok((out.table, None));
    }
    let Value::UserData(data) = value else {
        return Err(Error::runtime("expected a scan cursor"));
    };
    let c = data.borrow::<Cursor>()?;
    let key = c.key.as_ref().map(mlua::String::as_bytes);
    let mut page = Page {
        plan: &c.plan,
        limit,
        batch,
        out,
    };
    let mut next = None;
    let next = loop {
        let position = next.as_ref().unwrap_or(&c.position);
        let request = ScanWindow {
            key: key.as_deref(),
            #[cfg(feature = "rocksdb")]
            plan: &c.plan,
            position,
        };
        let result = B::page(lua, request, |source, capacity| {
            page.batch = batch.min(capacity);
            page.read_source(source, request.key, request.position)
        })?;
        if matches!(result, Position::Done) || page.out.count >= limit {
            break result;
        }
        page.limit = limit - page.out.count;
        next = Some(result);
    };
    let rest = (!matches!(next, Position::Done)).then(|| Cursor {
        key: c.key.clone(),
        plan: c.plan.clone(),
        position: next,
    });
    if page.out.count == 0 {
        mark_empty(lua, &page.out.table)?;
    }
    Ok((page.out.table, rest))
}

pub(crate) fn register<B: Backend>(
    lua: &Lua,
    ts: &Table,
    legacy_next: mlua::Function,
    memory: usize,
) -> Result<()> {
    ts.set("any", Variable(None))?;
    ts.set("null", Value::NULL)?;
    ts.set(
        "var",
        lua.create_function(|_, value: Value| {
            let id = index(&value)?;
            if id > u32::MAX as usize {
                return Err(Error::runtime("binding number exceeds u32"));
            }
            Ok(Variable(Some(id)))
        })?,
    )?;
    ts.set(
        "pack",
        lua.create_function(move |lua, value: Value| {
            lua.create_string(encode(&value, true, memory)?)
        })?,
    )?;
    ts.set(
        "unpack",
        lua.create_function(|lua, value: Value| {
            let input = value
                .as_string()
                .ok_or_else(|| Error::runtime("expected a packed string"))?
                .as_bytes();
            let mut row = Row::default();
            row.column(&input, true)
                .map_err(|_| ScanError::InvalidTuple)?;
            project(
                &Rows {
                    lua,
                    table: lua.create_table()?,
                    count: 0,
                },
                &row.0,
            )
        })?,
    )?;
    for (name, kind) in [
        ("scan", Kind::Keys),
        ("sscan", Kind::Set),
        ("hscan", Kind::Hash),
        ("zscan", Kind::Zset),
        ("lscan", Kind::List),
    ] {
        ts.set(
            name,
            lua.create_function(move |lua, mut args: MultiValue| {
                let key = if matches!(kind, Kind::Keys) {
                    None
                } else if let Some(Value::String(key)) = args.pop_front() {
                    Some(key)
                } else {
                    return Err(Error::runtime("expected a binary collection key"));
                };
                let opts = match args.pop_front() {
                    None | Some(Value::Nil) => lua.create_table()?,
                    Some(Value::Table(t)) => t,
                    _ => return Err(Error::runtime("expected scan options")),
                };
                if !args.is_empty() {
                    return Err(Error::runtime("too many scan arguments"));
                }
                cursor(kind, key, opts, memory)
            })?,
        )?;
    }
    ts.set(
        "next",
        lua.create_function(move |lua, mut args: MultiValue| {
            if matches!(args.front(), Some(Value::String(_))) {
                return legacy_next.call::<MultiValue>(args);
            }
            if args.len() != 2 {
                return Err(Error::runtime("expected a cursor and a limit"));
            }
            let cursor = args.pop_front().unwrap();
            let (rows, rest) = read::<B>(lua, cursor, positive(&args[0])?, usize::MAX)?;
            Ok(MultiValue::from_vec(vec![
                Value::Table(rows),
                lua.pack(rest)?,
            ]))
        })?,
    )?;
    ts.set(
        "all",
        lua.create_function(|lua, (c, opts): (Value, Option<Table>)| {
            let mut batch = usize::MAX;
            if let Some(opts) = opts {
                opts.for_each::<Value, Value>(|k, v| {
                    if option(&k)? != "limit" {
                        return Err(Error::runtime("expected limit"));
                    }
                    if !v.as_string().is_some_and(|s| s == "infinity") {
                        batch = positive(&v)?;
                    }
                    Ok(())
                })?;
            }
            Ok(read::<B>(lua, c, usize::MAX, batch)?.0)
        })?,
    )?;
    Ok(())
}
