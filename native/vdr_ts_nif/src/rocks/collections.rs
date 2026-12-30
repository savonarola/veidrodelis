use super::*;
use crate::read_commands::encode_score;
use crate::{matcher::ScanRows, storage::Bytes};
use rocksdb::SnapshotWithThreadMode;
mod stores;

const CENTER: u64 = 1 << 63;
rustler::atoms! { left, right, before, after, included, excluded, unbounded, nx, xx, gt, lt, ch, incr }

fn number(bytes: &[u8]) -> NifResult<u64> {
    Ok(u64::from_be_bytes(
        bytes.try_into().map_err(|_| failure(invalid_data()))?,
    ))
}

impl Kind {
    pub(super) fn decode(value: Option<&[u8]>) -> NifResult<Self> {
        match value {
            None => Ok(Self::Missing),
            Some([0, ..]) => Ok(Self::String),
            Some(HASH) => Ok(Self::Hash),
            Some([2, count @ ..]) => Ok(Self::Set(number(count)?)),
            Some([3, count @ ..]) => Ok(Self::Sorted(number(count)?)),
            Some([4, bounds @ ..]) if bounds.len() == 16 => {
                let first = number(&bounds[..8])?;
                let end = number(&bounds[8..])?;
                if end <= first {
                    return Err(failure(invalid_data()));
                }
                Ok(Self::List(first, end))
            }
            _ => Err(failure(invalid_data())),
        }
    }
}

// Encode scores so byte order matches numeric order, including negative values.
fn sortable(score: f64) -> NifResult<[u8; 8]> {
    if score.is_nan() {
        return Err(Error::BadArg);
    }
    let bits = if score == 0.0 { 0 } else { score.to_bits() };
    Ok(if bits & CENTER == 0 {
        bits ^ CENTER
    } else {
        !bits
    }
    .to_be_bytes())
}

fn score(bytes: &[u8]) -> NifResult<f64> {
    let bits = number(bytes)?;
    Ok(f64::from_bits(if bits & CENTER == 0 {
        !bits
    } else {
        bits ^ CENTER
    }))
}

impl Batch<'_> {
    // Each collection prefix ends in zero. Copy both sorted-set indexes and
    // preserve list positions while assigning the destination a new generation.
    pub(super) fn copy_rows(&self, from: &[u8], to: &[u8]) -> NifResult<()> {
        self.walk(stores::Range::new(from), |key| {
            self.copy_item(key.to_vec(), [to, &key[from.len()..]].concat())
        })
    }

    pub(super) fn collection<'a>(
        &mut self,
        env: Env<'a>,
        db: u32,
        op: Command<'a>,
        replies: bool,
    ) -> NifResult<Term<'a>> {
        use Command::*;
        let get_deleted = matches!(op, Hgetdel(..)) && replies;
        let reverse = matches!(op, Zpopmax(..));
        let by_score = matches!(op, Zremrangebyscore(..));
        let count = match op {
            Hdel(key, fields) | Hgetdel(key, fields) => {
                let name = root(db, &key);
                let (kind, id) = self.kind(&name)?;
                if !matches!(kind, Kind::Missing | Kind::Hash) {
                    return Err(failure(wrongtype()));
                }
                let p = prefix(id);
                let mut values = Vec::new();
                let mut removed = 0u64;
                for field in fields {
                    let k = [p.as_slice(), &field].concat();
                    let old = if kind == Kind::Missing {
                        None
                    } else {
                        self.writes.get_pinned(&k).map_err(io_error)?
                    };
                    if get_deleted {
                        values.push(old.as_deref().map(|v| binary(env, v)));
                    }
                    if old.is_some() {
                        self.writes.delete(k).map_err(io_error)?;
                        removed += 1;
                    }
                }
                if removed > 0 {
                    // The transaction iterator includes earlier inserts and deletes.
                    let mut it = self.writes.raw_iterator();
                    it.seek(&p);
                    it.status().map_err(io_error)?;
                    if !it.key().is_some_and(|k| k.starts_with(&p)) {
                        self.writes.delete(name).map_err(io_error)?;
                    }
                }
                return Ok(if get_deleted {
                    values.encode(env)
                } else {
                    removed.encode(env)
                });
            }
            Hsetnx(key, field, value) => {
                let (kind, id) = self.kind(&root(db, &key))?;
                let p = prefix(id);
                if kind == Kind::Hash
                    && self
                        .writes
                        .get_pinned([p.as_slice(), &field].concat())
                        .map_err(io_error)?
                        .is_some()
                {
                    return Ok(false.encode(env));
                }
                self.stage(env, db, Hset(key, field, value), false)?;
                return Ok(true.encode(env));
            }
            Smove(src, dst, m) => {
                let (kind, id) = self.kind(&root(db, &src))?;
                if !matches!(kind, Kind::Missing | Kind::Set(_)) {
                    return Err(failure(wrongtype()));
                }
                let p = prefix(id);
                if kind == Kind::Missing
                    || self
                        .writes
                        .get_pinned([p.as_slice(), &[0], &m].concat())
                        .map_err(io_error)?
                        .is_none()
                {
                    return Ok(false.encode(env));
                }
                if src.as_slice() != dst.as_slice() {
                    self.update_members(db, &dst, false, std::iter::once((m, Some(0.0))))?;
                    self.update_members(db, &src, false, std::iter::once((m, None)))?;
                }
                return Ok(true.encode(env));
            }
            Zincrby(key, delta, m) => {
                let (kind, id) = self.kind(&root(db, &key))?;
                if !matches!(kind, Kind::Missing | Kind::Sorted(_)) {
                    return Err(failure(wrongtype()));
                }
                let p = prefix(id);
                let old = self
                    .writes
                    .get([p.as_slice(), &[0], &m].concat())
                    .map_err(io_error)?;
                let value = old.as_deref().map(score).transpose()?.unwrap_or(0.0) + delta;
                self.update_members(db, &key, true, std::iter::once((m, Some(value))))?;
                return Ok(encode_score(env, value));
            }
            Zpopmin(key, _)
            | Zpopmax(key, _)
            | Zremrangebyrank(key, ..)
            | Zremrangebyscore(key, ..)
            | Zremrangebylex(key, ..) => {
                let name = root(db, &key);
                let (kind, id) = self.kind(&name)?;
                let len = match kind {
                    Kind::Missing => 0,
                    Kind::Sorted(n) => n,
                    _ => return Err(failure(wrongtype())),
                };
                let base = prefix(id);
                let mut p = base.clone();
                let ordered = !matches!(op, Zremrangebylex(..));
                p.push(u8::from(ordered));
                let mut range = stores::Range::new(&p);
                let pop = matches!(op, Zpopmin(..) | Zpopmax(..)) && replies;
                match op {
                    Zpopmin(_, n) | Zpopmax(_, n) => {
                        range.reverse = reverse;
                        range.take = n as u64;
                    }
                    Zremrangebyrank(_, a, b) => {
                        let (lo, hi) = bounds(len, a, b);
                        range.skip = lo;
                        range.take = hi - lo;
                        if range.take == len {
                            self.replace(db, &key, None)?;
                            return Ok(len.encode(env));
                        }
                    }
                    Zremrangebyscore(_, lo, hi) | Zremrangebylex(_, lo, hi) => {
                        let edge = |term: Term, upper: bool| -> NifResult<Vec<u8>> {
                            let mut k = p.clone();
                            if term.decode::<Atom>().ok() == Some(unbounded()) {
                                if upper {
                                    *k.last_mut().unwrap() += 1;
                                }
                                return Ok(k);
                            }
                            let (v, inclusive) =
                                if let Ok((mode, v)) = term.decode::<(Atom, Term)>() {
                                    if mode != included() && mode != excluded() {
                                        return Err(Error::BadArg);
                                    }
                                    (v, mode == included())
                                } else {
                                    (term, true)
                                };
                            if by_score {
                                let code = u64::from_be_bytes(range_score(v)?)
                                    + u64::from(inclusive == upper);
                                k.extend(code.to_be_bytes());
                            } else {
                                k.extend(v.decode::<Binary>()?.as_slice());
                                if inclusive == upper {
                                    k.push(0);
                                }
                            }
                            Ok(k)
                        };
                        range.start = edge(lo, false)?;
                        range.end = edge(hi, true)?;
                    }
                    _ => unreachable!(),
                }
                let mut removed = 0u64;
                let mut values = Vec::new();
                if len > 0 {
                    self.walk(range, |k| {
                        let tail = &k[p.len()..];
                        let other = if ordered {
                            let (s, m) = tail
                                .split_at_checked(8)
                                .ok_or_else(|| failure(invalid_data()))?;
                            if pop {
                                values.push((binary(env, m), encode_score(env, score(s)?)));
                            }
                            [base.as_slice(), &[0], m].concat()
                        } else {
                            let s = self
                                .writes
                                .get(k)
                                .map_err(io_error)?
                                .ok_or_else(|| failure(invalid_data()))?;
                            [base.as_slice(), &[1], &s, tail].concat()
                        };
                        self.writes.delete(other).map_err(io_error)?;
                        self.writes.delete(k).map_err(io_error)?;
                        removed += 1;
                        Ok(())
                    })?;
                    let remaining = len
                        .checked_sub(removed)
                        .ok_or_else(|| failure(invalid_data()))?;
                    if remaining == 0 {
                        self.writes.delete(name).map_err(io_error)?;
                    } else if removed > 0 {
                        self.put_root(&name, id, &[&[3][..], &remaining.to_be_bytes()].concat())?;
                    }
                }
                return Ok(if pop {
                    values.encode(env)
                } else {
                    removed.encode(env)
                });
            }
            Sadd(key, values) => {
                self.update_members(db, &key, false, values.into_iter().map(|m| (m, Some(0.0))))
            }
            Srem(key, values) => {
                self.update_members(db, &key, false, values.into_iter().map(|m| (m, None)))
            }
            Zrem(key, values) => {
                self.update_members(db, &key, true, values.into_iter().map(|m| (m, None)))
            }
            Zadd(key, pairs, opts) if opts.is_empty() => {
                self.update_members(db, &key, true, pairs.into_iter().map(|(s, m)| (m, Some(s))))
            }
            Zadd(key, pairs, opts) => {
                let options = opts
                    .into_iter()
                    .map(|o| o.decode::<Atom>())
                    .collect::<NifResult<Vec<_>>>()?;
                let has = |a| options.contains(&a);
                if options
                    .iter()
                    .any(|a| ![nx(), xx(), gt(), lt(), ch(), incr()].contains(a))
                    || (has(nx()) && (has(xx()) || has(gt()) || has(lt())))
                    || (has(gt()) && has(lt()))
                    || (has(incr()) && pairs.len() != 1)
                {
                    return Err(Error::BadArg);
                }
                let mut changed = 0u64;
                let mut increment = None;
                for (score_arg, m) in pairs {
                    let (kind, id) = self.kind(&root(db, &key))?;
                    if !matches!(kind, Kind::Missing | Kind::Sorted(_)) {
                        return Err(failure(wrongtype()));
                    }
                    let p = prefix(id);
                    let old = self
                        .writes
                        .get([p.as_slice(), &[0], &m].concat())
                        .map_err(io_error)?;
                    let old = old.as_deref().map(score).transpose()?;
                    if (has(nx()) && old.is_some()) || (has(xx()) && old.is_none()) {
                        continue;
                    }
                    let value = if has(incr()) {
                        old.unwrap_or_default() + score_arg
                    } else {
                        score_arg
                    };
                    if old.is_some_and(|s| (has(gt()) && value <= s) || (has(lt()) && value >= s)) {
                        continue;
                    }
                    self.update_members(db, &key, true, std::iter::once((m, Some(value))))?;
                    increment = Some(value);
                    changed += u64::from(old.is_none() || (has(ch()) && old != Some(value)));
                }
                return Ok(if has(incr()) {
                    increment.map(|v| encode_score(env, v)).encode(env)
                } else {
                    changed.encode(env)
                });
            }
            Lmove(src, dst, _, _) | Rpoplpush(src, dst) => {
                let (from, to) = match op {
                    Lmove(_, _, a, b) => (a, b),
                    _ => (right(), left()),
                };
                if ![left(), right()].contains(&from) || ![left(), right()].contains(&to) {
                    return Err(Error::BadArg);
                }
                let pop = if from == left() { Lpop(src) } else { Rpop(src) };
                let item = self.list(env, db, &src, pop, true)?;
                if let Ok(value) = item.decode::<Binary>() {
                    let push = if to == left() {
                        Lpush(dst, vec![value])
                    } else {
                        Rpush(dst, vec![value])
                    };
                    self.list(env, db, &dst, push, false)?;
                }
                return Ok(item);
            }
            Lpush(k, _)
            | Rpush(k, _)
            | Lpushx(k, _)
            | Rpushx(k, _)
            | Lpop(k)
            | Rpop(k)
            | LpopCount(k, _)
            | RpopCount(k, _)
            | Lset(k, ..)
            | Lrem(k, ..)
            | Linsert(k, ..)
            | Ltrim(k, ..) => return self.list(env, db, &k, op, replies),
            other => self.store_result(db, other),
        }?;
        Ok(count.encode(env))
    }

    fn update_members<'a>(
        &mut self,
        db: u32,
        key: &[u8],
        sorted: bool,
        updates: impl Iterator<Item = (Binary<'a>, Option<f64>)>,
    ) -> NifResult<u64> {
        let name = root(db, key);
        let (kind, id) = self.collection_id(&name)?;
        let prefix = prefix(id);
        let mut count = match kind {
            Kind::Missing => 0,
            Kind::Sorted(n) if sorted => n,
            Kind::Set(n) if !sorted => n,
            _ => return Err(failure(wrongtype())),
        };
        let initial = count;
        for (member, update) in updates {
            let index = [prefix.as_slice(), &[0], member.as_slice()].concat();
            let old = self.writes.get(&index).map_err(io_error)?;
            let new = match update {
                None => None,
                Some(s) if sorted => Some(sortable(s)?.to_vec()),
                Some(_) => Some(Vec::new()),
            };
            if old == new {
                continue;
            }
            let ordered = |s: &[u8]| [prefix.as_slice(), &[1], s, member.as_slice()].concat();
            if let Some(previous) = old {
                if sorted {
                    self.writes.delete(ordered(&previous)).map_err(io_error)?;
                }
                count = count
                    .checked_sub(1)
                    .ok_or_else(|| failure(invalid_data()))?;
            }
            if let Some(value) = &new {
                self.writes.put(&index, value).map_err(io_error)?;
                if sorted {
                    self.writes.put(ordered(value), []).map_err(io_error)?;
                }
                count = count
                    .checked_add(1)
                    .ok_or_else(|| failure(invalid_data()))?;
            } else {
                self.writes.delete(&index).map_err(io_error)?;
            }
        }
        if count == 0 {
            self.writes.delete(&name).map_err(io_error)?;
        } else {
            let tag = if sorted { 3 } else { 2 };
            self.put_root(&name, id, &[&[tag][..], &count.to_be_bytes()].concat())?;
        }
        Ok(initial.abs_diff(count))
    }

    fn list<'a>(
        &mut self,
        env: Env<'a>,
        db: u32,
        key: &[u8],
        op: Command<'a>,
        replies: bool,
    ) -> NifResult<Term<'a>> {
        use Command::*;
        let left = matches!(op, Lpush(..) | Lpushx(..) | Lpop(..) | LpopCount(..));
        let name = root(db, key);
        let (kind, id) = if matches!(op, Lpush(..) | Rpush(..)) {
            self.collection_id(&name)?
        } else {
            self.kind(&name)?
        };
        let prefix = prefix(id);
        let (mut first, mut end) = match kind {
            Kind::Missing => (CENTER, CENTER),
            Kind::List(a, b) => (a, b),
            _ => return Err(failure(wrongtype())),
        };
        let entry = |n: u64| [prefix.as_slice(), &n.to_be_bytes()].concat();
        let result = match op {
            Lpushx(..) | Rpushx(..) if kind == Kind::Missing => return Ok(0u64.encode(env)),
            Lpush(_, values) | Rpush(_, values) | Lpushx(_, values) | Rpushx(_, values) => {
                for value in values {
                    if left {
                        first = first.checked_sub(1).ok_or(Error::BadArg)?;
                        self.writes
                            .put(entry(first), value.as_slice())
                            .map_err(io_error)?;
                    } else {
                        self.writes
                            .put(entry(end), value.as_slice())
                            .map_err(io_error)?;
                        end = end.checked_add(1).ok_or(Error::BadArg)?;
                    }
                }
                (end - first).encode(env)
            }
            Lset(_, index, value) => {
                let pos = if index < 0 {
                    end.checked_sub(index.unsigned_abs())
                } else {
                    first.checked_add(index as u64)
                };
                let pos = pos
                    .filter(|i| *i >= first && *i < end)
                    .ok_or(Error::BadArg)?;
                self.writes
                    .put(entry(pos), value.as_slice())
                    .map_err(io_error)?;
                return Ok(true.encode(env));
            }
            Ltrim(_, a, b) => {
                let (lo, hi) = bounds(end - first, a, b);
                if lo == hi {
                    self.replace(db, key, None)?;
                    return Ok(true.encode(env));
                }
                for i in (first..first + lo).chain(first + hi..end) {
                    self.writes.delete(entry(i)).map_err(io_error)?;
                }
                end = first + hi;
                first += lo;
                true.encode(env)
            }
            Linsert(_, direction, pivot, value) => {
                if direction != before() && direction != after() {
                    return Err(Error::BadArg);
                }
                if first == end {
                    return Ok(0i64.encode(env));
                }
                let mut pos = first;
                while pos < end
                    && self
                        .writes
                        .get_pinned(entry(pos))
                        .map_err(io_error)?
                        .as_deref()
                        != Some(pivot.as_slice())
                {
                    pos += 1;
                }
                if pos == end {
                    return Ok((-1i64).encode(env));
                }
                pos += u64::from(direction == after());
                if pos - first < end - pos {
                    for i in first..pos {
                        self.copy_item(entry(i), entry(i - 1))?;
                    }
                    first = first.checked_sub(1).ok_or(Error::BadArg)?;
                    pos -= 1;
                } else {
                    for i in (pos..end).rev() {
                        self.copy_item(entry(i), entry(i + 1))?;
                    }
                    end = end.checked_add(1).ok_or(Error::BadArg)?;
                }
                self.writes
                    .put(entry(pos), value.as_slice())
                    .map_err(io_error)?;
                (end - first).encode(env)
            }
            Lrem(_, count, target) => {
                let mut removed = 0u64;
                let len = end - first;
                for step in 0..len {
                    let i = if count < 0 {
                        end - 1 - step
                    } else {
                        first + step
                    };
                    if (count == 0 || removed < count.unsigned_abs())
                        && self
                            .writes
                            .get_pinned(entry(i))
                            .map_err(io_error)?
                            .as_deref()
                            == Some(target.as_slice())
                    {
                        removed += 1;
                    } else if removed > 0 {
                        let dest = if count < 0 { i + removed } else { i - removed };
                        self.copy_item(entry(i), entry(dest))?;
                    }
                }
                let start = if count < 0 { first } else { end - removed };
                for i in start..start + removed {
                    self.writes.delete(entry(i)).map_err(io_error)?;
                }
                if count < 0 {
                    first += removed;
                } else {
                    end -= removed;
                }
                removed.encode(env)
            }
            _ => {
                let count = match op {
                    LpopCount(_, n) | RpopCount(_, n) => Some(n),
                    _ => None,
                };
                let mut values = Vec::new();
                for _ in 0..(end - first).min(count.unwrap_or(1) as u64) {
                    let pos = if left {
                        first += 1;
                        first - 1
                    } else {
                        end -= 1;
                        end
                    };
                    let k = entry(pos);
                    if replies {
                        let value = self
                            .writes
                            .get_pinned(&k)
                            .map_err(io_error)?
                            .ok_or_else(|| failure(invalid_data()))?;
                        values.push(binary(env, &value));
                    }
                    self.writes.delete(k).map_err(io_error)?;
                }
                if count.is_some() {
                    values.encode(env)
                } else {
                    values.pop().encode(env)
                }
            }
        };
        if first == end {
            self.writes.delete(&name).map_err(io_error)?;
        } else {
            self.put_root(
                &name,
                id,
                &[&[4][..], &first.to_be_bytes(), &end.to_be_bytes()].concat(),
            )?;
        }
        Ok(result)
    }

    fn copy_item(&self, src: Vec<u8>, dst: Vec<u8>) -> NifResult<()> {
        let value = self
            .writes
            .get(src)
            .map_err(io_error)?
            .ok_or_else(|| failure(invalid_data()))?;
        self.writes.put(dst, value).map_err(io_error)
    }
}

#[derive(rustler::NifTaggedEnum)]
pub(super) enum Read<'a> {
    Keys((bool, Edge<'a>, Edge<'a>), usize),
    Get(Binary<'a>),
    Smembers(Binary<'a>),
    Sunion(Vec<Binary<'a>>),
    Sinter(Vec<Binary<'a>>),
    Sdiff(Vec<Binary<'a>>),
    Sintercard(Vec<Binary<'a>>),
    Hgetall(Binary<'a>),
    Hpage(Binary<'a>, (bool, Edge<'a>, Edge<'a>), usize),
    Spage(Binary<'a>, (bool, Edge<'a>, Edge<'a>), usize),
    Zpage(Binary<'a>, (bool, Edge<'a>, Edge<'a>), usize),
    Hrandfield(Binary<'a>, i64, bool),
    Hkeys(Binary<'a>),
    Hvals(Binary<'a>),
    Hmget(Binary<'a>, Vec<Binary<'a>>),
    Hlen(Binary<'a>),
    Scard(Binary<'a>),
    Llen(Binary<'a>),
    Hget(Binary<'a>, Binary<'a>),
    Hexists(Binary<'a>, Binary<'a>),
    Hstrlen(Binary<'a>, Binary<'a>),
    Sismember(Binary<'a>, Binary<'a>),
    Smismember(Binary<'a>, Vec<Binary<'a>>),
    Srandmember(Binary<'a>, i64),
    Zscore(Binary<'a>, Binary<'a>),
    Zcard(Binary<'a>),
    Zrank(Binary<'a>, Binary<'a>),
    Zrevrank(Binary<'a>, Binary<'a>),
    Zcount(Binary<'a>, Term<'a>, Term<'a>),
    Zrange(Binary<'a>, i64, i64, bool),
    Zrangebyscore(Binary<'a>, Term<'a>, Term<'a>, bool),
    Lrange(Binary<'a>, i64, i64),
}

// Dropping the optimistic transaction discards the preview.
fn bounds(len: u64, from: i64, to: i64) -> (u64, u64) {
    let len = i128::from(len);
    let relative = |i: i64| {
        if i < 0 {
            len + i128::from(i)
        } else {
            i128::from(i)
        }
    };
    let lo = relative(from).clamp(0, len);
    let hi = (relative(to) + 1).clamp(lo, len);
    (lo as u64, hi as u64)
}

fn range_score(term: Term) -> NifResult<[u8; 8]> {
    sortable(
        crate::write_commands::decode_score(term)
            .or_else(|_| term.decode::<i64>().map(|n| n as f64))?,
    )
}

fn set_algebra<'a>(
    env: Env<'a>,
    view: &SnapshotWithThreadMode<impl rocksdb::DBAccess>,
    db: u32,
    op: &Read,
    keys: &[Binary],
) -> NifResult<Term<'a>> {
    use std::{cmp::Reverse, collections::BinaryHeap};
    let union = matches!(op, Read::Sunion(_));
    let difference = matches!(op, Read::Sdiff(_));
    let count_only = matches!(op, Read::Sintercard(_));
    let mut sources = Vec::new();
    let mut rows = Vec::<Binary>::new();
    let mut count = 0u64;
    for (i, key) in keys.iter().enumerate() {
        let value = view.get_pinned(root(db, key)).map_err(io_error)?;
        let (kind, id) = metadata(value.as_deref())?;
        let len = match kind {
            Kind::Set(n) => n,
            Kind::Missing if union || (difference && i > 0) => continue,
            Kind::Missing if i == 0 => 0,
            Kind::Missing => {
                return Ok(if count_only {
                    count.encode(env)
                } else {
                    rows.encode(env)
                })
            }
            _ => return Err(failure(wrongtype())),
        };
        let mut p = prefix(id);
        p.push(0);
        sources.push((len, p));
    }
    if union {
        // Merge sorted member indexes with one pending member per source.
        let mut cursors = Vec::new();
        let mut heads = BinaryHeap::new();
        for (i, (_, p)) in sources.iter().enumerate() {
            let mut it = view.raw_iterator();
            it.seek(p);
            if let Some(m) = it.key().and_then(|k| k.strip_prefix(p.as_slice())) {
                heads.push(Reverse((m.to_vec(), i)));
            }
            cursors.push(it);
        }
        while let Some(Reverse((member, i))) = heads.pop() {
            if rows.last().map(Binary::as_slice) != Some(member.as_slice()) {
                rows.push(binary(env, &member));
            }
            let it = &mut cursors[i];
            it.next();
            if let Some(m) = it
                .key()
                .and_then(|k| k.strip_prefix(sources[i].1.as_slice()))
            {
                heads.push(Reverse((m.to_vec(), i)));
            }
        }
        for it in cursors {
            it.status().map_err(io_error)?;
        }
    } else if !sources.is_empty() {
        // Difference starts with the first set. Intersection can start with the smallest.
        let index = if difference {
            0
        } else {
            sources
                .iter()
                .enumerate()
                .min_by_key(|(_, s)| s.0)
                .unwrap()
                .0
        };
        let (len, p) = sources.swap_remove(index);
        if count_only && sources.is_empty() {
            return Ok(len.encode(env));
        }
        scan_rows(view, p, (false, None, None), len as usize, |member, _| {
            for (_, other) in &sources {
                let present = view
                    .get_pinned([other.as_slice(), member].concat())
                    .map_err(io_error)?
                    .is_some();
                if present == difference {
                    return Ok(());
                }
            }
            count += 1;
            if !count_only {
                rows.push(binary(env, member));
            }
            Ok(())
        })?;
    }
    Ok(if count_only {
        count.encode(env)
    } else {
        rows.encode(env)
    })
}

fn hash_len(
    view: &SnapshotWithThreadMode<impl rocksdb::DBAccess>,
    prefix: &[u8],
) -> NifResult<usize> {
    let mut count = 0;
    let mut it = view.raw_iterator();
    it.seek(prefix);
    while it.key().is_some_and(|k| k.starts_with(prefix)) {
        count += 1;
        it.next();
    }
    it.status().map_err(io_error)?;
    Ok(count)
}

fn random_rows<'a>(
    env: Env<'a>,
    view: &SnapshotWithThreadMode<impl rocksdb::DBAccess>,
    prefix: Vec<u8>,
    cardinality: Option<usize>,
    count: i64,
    values: bool,
) -> NifResult<Term<'a>> {
    use rand::RngExt;
    if count == 0 {
        return Ok(Term::list_new_empty(env));
    }
    if count < -1_000_000 {
        return Err(failure(sample_limit()));
    }
    // Sample positions on the same snapshot, then read them in index order.
    // Only the selected rows are copied into the caller's heap.
    let len = match cardinality {
        Some(n) => n,
        None => hash_len(view, &prefix)?,
    };
    if len == 0 {
        return Ok(Term::list_new_empty(env));
    }
    let mut rng = rand::rng();
    let mut positions: Vec<(usize, usize)> = if count < 0 {
        (0..count.unsigned_abs() as usize)
            .map(|i| (rng.random_range(0..len), i))
            .collect()
    } else {
        rand::seq::index::sample(&mut rng, len, len.min(count as usize))
            .into_iter()
            .enumerate()
            .map(|(i, pos)| (pos, i))
            .collect()
    };
    positions.sort_unstable();
    let mut rows = vec![Term::list_new_empty(env); positions.len()];
    let stop = positions.last().unwrap().0 + 1;
    let mut picks = positions.into_iter().peekable();
    let mut index = 0;
    scan_rows(view, prefix, (false, None, None), stop, |field, value| {
        if picks.peek().is_some_and(|p| p.0 == index) {
            let f = binary(env, field);
            let row = if values {
                (f, binary(env, value)).encode(env)
            } else {
                f.encode(env)
            };
            while let Some((_, out)) = picks.next_if(|p| p.0 == index) {
                rows[out] = row;
            }
        }
        index += 1;
        Ok(())
    })?;
    Ok(rows.encode(env))
}

pub(super) fn read<'a>(
    env: Env<'a>,
    view: &SnapshotWithThreadMode<impl rocksdb::DBAccess>,
    db: u32,
    op: Read,
) -> NifResult<Term<'a>> {
    use Read::*;
    let key = match &op {
        Keys(bounds, count) => {
            let mut rows = Vec::new();
            scan_rows(view, root(db, &[]), *bounds, *count, |k, _| {
                rows.push(binary(env, k));
                Ok(())
            })?;
            return Ok(rows.encode(env));
        }
        Sunion(keys) | Sinter(keys) | Sdiff(keys) | Sintercard(keys) => {
            return set_algebra(env, view, db, &op, keys)
        }
        Get(k)
        | Smembers(k)
        | Hgetall(k)
        | Hpage(k, ..)
        | Spage(k, ..)
        | Zpage(k, ..)
        | Hrandfield(k, ..)
        | Hkeys(k)
        | Hvals(k)
        | Hmget(k, _)
        | Hlen(k)
        | Scard(k)
        | Llen(k)
        | Hget(k, _)
        | Hexists(k, _)
        | Hstrlen(k, _)
        | Sismember(k, _)
        | Smismember(k, _)
        | Srandmember(k, _)
        | Zscore(k, _)
        | Zcard(k)
        | Zrank(k, _)
        | Zrevrank(k, _)
        | Zcount(k, _, _)
        | Zrange(k, _, _, _)
        | Zrangebyscore(k, _, _, _)
        | Lrange(k, _, _) => k.as_slice(),
    };
    let value = view.get_pinned(root(db, key)).map_err(io_error)?;
    let (kind, id) = metadata(value.as_deref())?;
    let mut prefix = prefix(id);
    let mut start = Vec::new();
    let mut limit = usize::MAX;
    let mut max_score = None;
    let mut scores = false;
    let mut skip = 0;
    let mut backwards = false;
    let reverse_rank = matches!(op, Zrevrank(..));
    match (op, kind) {
        (Hpage(_, _, 0) | Spage(_, _, 0) | Zpage(_, _, 0), _) => {
            return Ok(Term::list_new_empty(env))
        }
        (Hpage(_, bounds, count), Kind::Hash)
        | (Spage(_, bounds, count), Kind::Set(_))
        | (Zpage(_, bounds, count), Kind::Sorted(_)) => {
            if kind != Kind::Hash {
                prefix.push(0);
            }
            let mut rows = Vec::new();
            scan_rows(view, prefix, bounds, count, |k, v| {
                let member = binary(env, k);
                rows.push(match kind {
                    Kind::Hash => (member, binary(env, v)).encode(env),
                    Kind::Sorted(_) => (encode_score(env, score(v)?), member).encode(env),
                    _ => member.encode(env),
                });
                Ok(())
            })?;
            return Ok(rows.encode(env));
        }
        (Hrandfield(_, count, values), Kind::Hash) => {
            return random_rows(env, view, prefix, None, count, values)
        }
        (Srandmember(_, count), Kind::Set(n)) => {
            prefix.push(0);
            return random_rows(env, view, prefix, Some(n as usize), count, false);
        }
        (Smembers(_), Kind::Set(_)) => prefix.push(0),
        (Hmget(_, fields), Kind::Missing | Kind::Hash) => {
            let mut rows = Vec::with_capacity(fields.len());
            for f in fields {
                let v = if kind == Kind::Missing {
                    None
                } else {
                    view.get_pinned([prefix.as_slice(), &f].concat())
                        .map_err(io_error)?
                };
                rows.push(v.map(|v| binary(env, &v)));
            }
            return Ok(rows.encode(env));
        }
        (what @ (Hgetall(_) | Hkeys(_) | Hvals(_)), Kind::Hash) => {
            let mut rows = Vec::new();
            scan_rows(view, prefix, (false, None, None), usize::MAX, |k, v| {
                rows.push(match what {
                    Hkeys(_) => binary(env, k).encode(env),
                    Hvals(_) => binary(env, v).encode(env),
                    _ => (binary(env, k), binary(env, v)).encode(env),
                });
                Ok(())
            })?;
            return Ok(rows.encode(env));
        }
        (Hlen(_) | Scard(_) | Llen(_), Kind::Missing) => return Ok(0u64.encode(env)),
        (Scard(_), Kind::Set(n)) => return Ok(n.encode(env)),
        (Llen(_), Kind::List(a, b)) => return Ok((b - a).encode(env)),
        (Hlen(_), Kind::Hash) => return Ok(hash_len(view, &prefix)?.encode(env)),
        (Get(_), Kind::String) => {
            return Ok(binary(env, &value.ok_or_else(|| failure(invalid_data()))?[1..]).encode(env))
        }
        (Get(_) | Hget(_, _) | Zscore(_, _) | Zrank(..) | Zrevrank(..), Kind::Missing) => {
            return Ok(rustler::types::atom::nil().encode(env))
        }
        (Hexists(..), Kind::Missing) => return Ok(false.encode(env)),
        (Hstrlen(..), Kind::Missing) => return Ok(0usize.encode(env)),
        (what @ (Hget(_, field) | Hexists(_, field) | Hstrlen(_, field)), Kind::Hash) => {
            prefix.extend(field.as_slice());
            let value = view.get_pinned(prefix).map_err(io_error)?;
            return Ok(match what {
                Hexists(..) => value.is_some().encode(env),
                Hstrlen(..) => value.as_ref().map_or(0, |v| v.len()).encode(env),
                _ => value.map(|v| binary(env, &v)).encode(env),
            });
        }
        (Smismember(_, members), Kind::Missing) => {
            return Ok(vec![false; members.len()].encode(env))
        }
        (Smismember(_, members), Kind::Set(_)) => {
            prefix.push(0);
            let base = prefix.len();
            let mut rows = Vec::with_capacity(members.len());
            for member in members {
                prefix.truncate(base);
                prefix.extend_from_slice(member.as_slice());
                rows.push(view.get_pinned(&prefix).map_err(io_error)?.is_some());
            }
            return Ok(rows.encode(env));
        }
        (Sismember(_, _), Kind::Missing) => return Ok(false.encode(env)),
        (Sismember(_, member), Kind::Set(_)) => {
            prefix.push(0);
            prefix.extend(member.as_slice());
            return Ok(view
                .get_pinned(prefix)
                .map_err(io_error)?
                .is_some()
                .encode(env));
        }
        (Zscore(_, member), Kind::Sorted(_)) => {
            prefix.push(0);
            prefix.extend(member.as_slice());
            let result = view.get_pinned(prefix).map_err(io_error)?;
            return Ok(result
                .as_deref()
                .map(score)
                .transpose()?
                .map(|s| encode_score(env, s))
                .encode(env));
        }
        (Zcard(_) | Zcount(..), Kind::Missing) => return Ok(0.encode(env)),
        (Zcard(_), Kind::Sorted(n)) => return Ok(n.encode(env)),
        (Zrank(_, member) | Zrevrank(_, member), Kind::Sorted(n)) => {
            let Some(value) = view
                .get([prefix.as_slice(), &[0], member.as_slice()].concat())
                .map_err(io_error)?
            else {
                return Ok(rustler::types::atom::nil().encode(env));
            };
            prefix.push(1);
            let target = [prefix.as_slice(), &value, member.as_slice()].concat();
            let mut it = view.raw_iterator();
            it.seek(&prefix);
            let mut rank = 0u64;
            while it.key().is_some_and(|k| k < target.as_slice()) {
                rank += 1;
                it.next();
            }
            it.status().map_err(io_error)?;
            if it.key() != Some(target.as_slice()) || rank >= n {
                return Err(failure(invalid_data()));
            }
            return Ok(if reverse_rank { n - rank - 1 } else { rank }.encode(env));
        }
        (Zcount(_, min, max), Kind::Sorted(_)) => {
            prefix.push(1);
            let mut it = view.raw_iterator();
            it.seek([prefix.as_slice(), &range_score(min)?].concat());
            let max = range_score(max)?;
            let mut count = 0u64;
            while let Some(tail) = it.key().and_then(|k| k.strip_prefix(prefix.as_slice())) {
                if tail.get(..8).ok_or_else(|| failure(invalid_data()))? > max.as_slice() {
                    break;
                }
                count += 1;
                it.next();
            }
            it.status().map_err(io_error)?;
            return Ok(count.encode(env));
        }
        (Zrange(_, from, to, with_scores), Kind::Sorted(n)) => {
            let (lo, hi) = bounds(n, from, to);
            limit = (hi - lo) as usize;
            backwards = n - hi < lo;
            skip = lo.min(n - hi);
            prefix.push(1);
            max_score = Some([255; 8]);
            scores = with_scores;
        }
        (_, Kind::Missing) => limit = 0,
        (Zrangebyscore(_, min, max, with_scores), Kind::Sorted(_)) => {
            prefix.push(1);
            start.extend(range_score(min)?);
            max_score = Some(range_score(max)?);
            scores = with_scores;
        }
        (Lrange(_, from, to), Kind::List(first, end)) => {
            let (lo, hi) = bounds(end - first, from, to);
            start.extend((first + lo).to_be_bytes());
            limit = (hi - lo) as usize;
        }
        _ => return Err(failure(wrongtype())),
    }
    let mut rows = Vec::new();
    if limit == 0 {
        return Ok(rows.encode(env));
    }
    let mut it = view.raw_iterator();
    if backwards {
        let mut upper = prefix.clone();
        *upper.last_mut().unwrap() = 2;
        it.seek_for_prev(upper);
    } else {
        it.seek([prefix.as_slice(), &start].concat());
    }
    for _ in 0..skip {
        if !it.valid() {
            break;
        }
        if backwards {
            it.prev()
        } else {
            it.next()
        }
    }
    while let Some(tail) = it.key().and_then(|k| k.strip_prefix(prefix.as_slice())) {
        let row = if let Some(max) = max_score {
            if tail.len() < 8 {
                return Err(failure(invalid_data()));
            }
            let (s, m) = tail.split_at(8);
            if s > max.as_slice() {
                break;
            }
            let member = binary(env, m);
            if scores {
                (member, encode_score(env, score(s)?)).encode(env)
            } else {
                member.encode(env)
            }
        } else if matches!(kind, Kind::List(..)) {
            binary(env, it.value().ok_or_else(|| failure(invalid_data()))?).encode(env)
        } else {
            binary(env, tail).encode(env)
        };
        rows.push(row);
        if rows.len() == limit {
            break;
        }
        if backwards {
            it.prev()
        } else {
            it.next()
        }
    }
    it.status().map_err(io_error)?;
    if backwards {
        rows.reverse();
    }
    Ok(rows.encode(env))
}

type Window<'a> = (Binary<'a>, (bool, Edge<'a>, Edge<'a>), bool, Option<u64>);

#[rustler::nif(name = "rocks_scan_rows", schedule = "DirtyIo")]
fn snapshot_rows<'a>(
    env: Env<'a>,
    store: &Store,
    n: u64,
    window: Term<'a>,
    count: usize,
) -> NifResult<Term<'a>> {
    let guard = store.db.read();
    let view = guard.as_ref().ok_or_else(|| failure(closed()))?.snapshot();
    Ok((ok(), page(&view, n, window, count)?).encode(env))
}

pub(super) fn page(
    view: &SnapshotWithThreadMode<impl rocksdb::DBAccess>,
    number: u64,
    window: Term,
    count: usize,
) -> NifResult<ScanRows> {
    let db = physical(view, number)?;
    if let Ok(bounds) = window.decode::<(bool, Edge, Edge)>() {
        let mut keys = Vec::new();
        scan_rows(view, root(db, &[]), bounds, count, |k, _| {
            keys.push(Bytes::new(k));
            Ok(())
        })?;
        return Ok(ScanRows::Keys(keys));
    }
    let (key, bounds, by_score, index) = window.decode::<Window>()?;
    let pinned = view.get_pinned(root(db, &key)).map_err(io_error)?;
    let (kind, id) = metadata(pinned.as_deref())?;
    let mut p = prefix(id);
    let mut rows = match kind {
        Kind::Missing => return Ok(ScanRows::Missing),
        Kind::String => return Ok(ScanRows::WrongType),
        Kind::List(first, end) => {
            let len = end - first;
            let reverse = bounds.0;
            let start = index.unwrap_or(if reverse { len - 1 } else { 0 });
            let start = if reverse { start.min(len - 1) } else { start };
            if start >= len {
                return Ok(ScanRows::Missing);
            }
            let position = binary(window.get_env(), &(first + start).to_be_bytes());
            let edge = Some((position, true));
            let range = if reverse {
                (true, None, edge)
            } else {
                (false, edge, None)
            };
            let mut values = Vec::new();
            scan_rows(view, p, range, count, |_, v| {
                values.push(Bytes::new(v));
                Ok(())
            })?;
            return Ok(ScanRows::List(start as usize, values));
        }
        Kind::Hash => ScanRows::Hash(Vec::new()),
        Kind::Set(_) => {
            p.push(0);
            ScanRows::Set(Vec::new())
        }
        Kind::Sorted(_) => {
            p.push(u8::from(by_score));
            ScanRows::Zset(Vec::new())
        }
    };
    scan_rows(view, p, bounds, count, |k, v| {
        match &mut rows {
            ScanRows::Hash(rows) => rows.push((Bytes::new(k), Bytes::new(v))),
            ScanRows::Set(rows) => rows.push(Bytes::new(k)),
            ScanRows::Zset(rows) if by_score => {
                let (s, m) = k
                    .split_at_checked(8)
                    .ok_or_else(|| failure(invalid_data()))?;
                rows.push((Bytes::new(m), score(s)?.to_bits()));
            }
            ScanRows::Zset(rows) => rows.push((Bytes::new(k), score(v)?.to_bits())),
            _ => unreachable!(),
        }
        Ok(())
    })?;
    Ok(rows)
}

fn decode_read(command: Term) -> NifResult<Read> {
    transaction::validate_lists(command)?;
    if let Ok(op) = command.decode::<Read>() {
        return Ok(op);
    }
    let parts = rustler::types::tuple::get_tuple(command)?;
    let (op, mut args) = parts.split_first().ok_or(Error::BadArg)?;
    let name = op.atom_to_string()?;
    let (kind, direction) = match name.as_str() {
        "first" | "last" | "next" | "prev" => ("", name.as_str()),
        "hfirst" | "hlast" | "hnext" | "hprev" | "sfirst" | "slast" | "snext" | "sprev"
        | "zfirst" | "zlast" | "znext" | "zprev" => name.split_at(1),
        _ => return Err(Error::BadArg),
    };
    let mut pop = || {
        let (head, tail) = args.split_first().ok_or(Error::BadArg)?;
        args = tail;
        head.decode::<Binary>()
    };
    let key = if kind.is_empty() { None } else { Some(pop()?) };
    let after = if matches!(direction, "next" | "prev") {
        Some(pop()?)
    } else {
        None
    };
    let [count, opts @ ..] = args else {
        return Err(Error::BadArg);
    };
    if opts.len() > 1 {
        return Err(Error::BadArg);
    }
    let count = count.decode()?;
    let range = crate::read_commands::lex_range(opts.first()).map_err(|_| Error::BadArg)?;
    let bounds = crate::matcher::page_bounds(
        command.get_env(),
        &range,
        after.as_deref(),
        matches!(direction, "last" | "prev"),
    )
    .decode()?;
    Ok(match (kind, key) {
        (_, None) => Read::Keys(bounds, count),
        ("h", Some(k)) => Read::Hpage(k, bounds, count),
        ("s", Some(k)) => Read::Spage(k, bounds, count),
        (_, Some(k)) => Read::Zpage(k, bounds, count),
    })
}

#[rustler::nif(name = "rocks_read_tx", schedule = "DirtyIo")]
fn read_tx<'a>(
    env: Env<'a>,
    store: ResourceArc<Store>,
    db: u64,
    commands: Vec<Term<'a>>,
) -> NifResult<(Atom, Vec<Term<'a>>)> {
    let guard = store.db.read();
    let database = guard.as_ref().ok_or_else(|| failure(closed()))?;
    let view = database.snapshot();
    let db = physical(&view, db)?;
    let mut results = Vec::with_capacity(commands.len());
    for command in commands {
        let result = decode_read(command).and_then(|op| match op {
            Read::Hmget(key, fields) => {
                hash_fields(env, database, &view, db, key, fields).map(|values| values.encode(env))
            }
            _ => read(env, &view, db, op),
        });
        let error = rustler::types::atom::error();
        results.push(match result {
            Ok(value) => (ok(), value).encode(env),
            Err(Error::BadArg) => (error, "Invalid read command or arguments").encode(env),
            Err(Error::Term(reason)) => {
                let term = reason.encode(env);
                if term == wrongtype().encode(env) {
                    (
                        error,
                        "WRONGTYPE: Operation against a key holding the wrong kind of value",
                    )
                        .encode(env)
                } else if term == sample_limit().encode(env) {
                    (error, SAMPLE_LIMIT).encode(env)
                } else {
                    return Err(Error::Term(reason));
                }
            }
            Err(err) => return Err(err),
        });
    }
    Ok((ok(), results))
}
