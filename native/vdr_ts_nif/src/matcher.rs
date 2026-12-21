use crate::handle::Source;
use crate::read_commands::{encode_score, field_binary, list, Results};
use crate::storage::types::ZSet;
use crate::storage::zset_index::ZSetIndexKey;
use crate::storage::{Bytes, LexRange, Score, StorageValue};
use crate::write_commands::decode_score;
use crate::{atoms, StorageInner};
use rustler::types::tuple;
use rustler::{Binary, Encoder, Env, NewBinary, Term};
use smallvec::SmallVec;
use std::borrow::Cow;
use std::ops::Bound::Included;
use std::ops::RangeBounds;

mod codec;
pub(crate) mod lua;
use codec::Scalar;

type Limits = (Option<usize>, Option<usize>);

#[derive(Clone, Copy, rustler::NifUnitEnum)]
enum Kind {
    Keys,
    Set,
    Hash,
    Zset,
    List,
}

enum Op<'a> {
    Open,
    Close,
    Binary(Cow<'a, [u8]>),
    Scalar(Scalar),
    Score(Score),
    Any,
    Bind(usize),
    Never,
}

struct Pattern<'a> {
    ops: Vec<Op<'a>>,
    variables: usize,
    range: LexRange,
    skip: usize,
}

impl<'a> Pattern<'a> {
    fn compile(pattern: Term<'a>) -> Self {
        let mut ops = Vec::new();
        let mut pending = vec![Some(pattern)];
        while let Some(item) = pending.pop() {
            let Some(term) = item else {
                ops.push(Op::Close);
                continue;
            };
            let op = if let Some(Ok(value)) = Scalar::from_term(term) {
                Op::Scalar(value)
            } else if let Ok(fields) = tuple::get_tuple(term) {
                pending.push(None);
                pending.extend(fields.into_iter().rev().map(Some));
                Op::Open
            } else if let Ok(b) = term.decode::<Binary>() {
                Op::Binary(Cow::Borrowed(b.as_slice()))
            } else if term.is_float() {
                Op::Score(ordered_float::OrderedFloat(term.decode().unwrap()))
            } else if let Ok(name) = term.atom_to_string() {
                match name.as_str() {
                    "_" => Op::Any,
                    "pos_inf" => Op::Score(ordered_float::OrderedFloat(f64::INFINITY)),
                    "neg_inf" => Op::Score(ordered_float::OrderedFloat(f64::NEG_INFINITY)),
                    "nan" => Op::Score(ordered_float::OrderedFloat(f64::NAN)),
                    _ => match name.strip_prefix('$').and_then(|s| s.parse::<u32>().ok()) {
                        Some(id) => Op::Bind(id as usize),
                        None => Op::Never,
                    },
                }
            } else {
                Op::Never
            };
            ops.push(op);
        }
        Self::new(ops)
    }

    fn new(mut ops: Vec<Op<'a>>) -> Self {
        let mut variables: Vec<_> = ops
            .iter()
            .filter_map(|op| match op {
                Op::Bind(id) => Some(*id),
                _ => None,
            })
            .collect();
        variables.sort_unstable();
        variables.dedup();
        for op in &mut ops {
            if let Op::Bind(id) = op {
                *id = variables.binary_search(id).unwrap();
            }
        }
        Self {
            ops,
            variables: variables.len(),
            range: LexRange::default(),
            skip: 0,
        }
    }

    // The ordered column is the first component of a hash or sorted set row.
    fn seek(&mut self, kind: Kind, packed: bool, object: bool) {
        if matches!(kind, Kind::List) {
            return;
        }
        let start = usize::from(matches!(kind, Kind::Hash | Kind::Zset));
        if let Some(Op::Binary(b)) = self.ops.get(start) {
            if !packed {
                self.range = exact(b);
            }
            return;
        }
        if !packed || !matches!(self.ops.get(start), Some(Op::Open)) {
            return;
        }
        let mut prefix = Vec::new();
        let mut depth = 0;
        let mut consumed = 0;
        let mut complete = false;
        for (i, op) in self.ops[start + 1..].iter().enumerate() {
            match op {
                Op::Binary(b) => pack_field(&mut prefix, b),
                Op::Scalar(value) => value.pack(&mut prefix, depth != 0),
                Op::Open => {
                    prefix.push(5);
                    depth += 1;
                }
                Op::Close if depth == 0 => {
                    complete = true;
                    break;
                }
                Op::Close => {
                    prefix.push(0);
                    depth -= 1;
                }
                _ => break,
            }
            // Only skip whole fields. A binding can never refer to a literal.
            if !object && depth == 0 {
                self.skip = prefix.len();
                consumed = i + 1;
            }
        }
        self.range = if complete {
            exact(&prefix)
        } else {
            tuple_prefix(prefix)
        };
        self.ops.drain(start + 1..start + 1 + consumed);
    }
}

fn tuple_prefix(mut prefix: Vec<u8>) -> LexRange {
    if prefix.is_empty() {
        return LexRange::default();
    }
    let min = Included(Bytes::new(&prefix));
    // FF continues an escaped zero and cannot start another element.
    prefix.push(255);
    LexRange {
        min,
        max: std::ops::Bound::Excluded(Bytes::new(&prefix)),
    }
}

fn pack_field(out: &mut Vec<u8>, bytes: &[u8]) {
    out.push(1);
    pack_string(out, bytes);
}

fn pack_string(out: &mut Vec<u8>, bytes: &[u8]) {
    for &byte in bytes {
        out.push(byte);
        if byte == 0 {
            out.push(255);
        }
    }
    out.push(0);
}

fn exact(bytes: &[u8]) -> LexRange {
    let key = Bytes::new(bytes);
    LexRange {
        min: Included(key.clone()),
        max: Included(key),
    }
}

// Each tuple records its span in this row's flat index, including its closing
// marker. A wildcard skips the span. Repeated bindings compare entire spans.
#[derive(PartialEq)]
enum Node<'a> {
    Open(usize),
    Close,
    Binary(Cow<'a, [u8]>),
    Scalar(Scalar),
    Score(Score),
}

#[derive(Default)]
struct Row<'a>(SmallVec<[Node<'a>; 12]>);

impl<'a> Row<'a> {
    fn open(&mut self) -> usize {
        let start = self.0.len();
        self.0.push(Node::Open(0));
        start
    }

    fn close(&mut self, start: usize) {
        self.0.push(Node::Close);
        self.0[start] = Node::Open(self.0.len() - start);
    }

    fn column(&mut self, mut bytes: &'a [u8], packed: bool) -> Result<(), ()> {
        if !packed {
            self.0.push(Node::Binary(Cow::Borrowed(bytes)));
            return Ok(());
        }
        let root = self.open();
        let mut parents = SmallVec::<[usize; 8]>::new();
        while let Some((&tag, rest)) = bytes.split_first() {
            bytes = rest;
            match tag {
                1 => self.0.push(Node::Binary(field(&mut bytes)?)),
                5 => parents.push(self.open()),
                0 if !parents.is_empty() => {
                    if let Some(rest) = bytes.strip_prefix(&[255]) {
                        bytes = rest;
                        self.0.push(Node::Scalar(Scalar::Null));
                    } else {
                        self.close(parents.pop().ok_or(())?);
                    }
                }
                _ => self.0.push(Node::Scalar(Scalar::read(tag, &mut bytes)?)),
            }
        }
        if !parents.is_empty() {
            return Err(());
        }
        self.close(root);
        Ok(())
    }

    fn span(&self, pos: usize) -> &[Node<'a>] {
        let size = match self.0[pos] {
            Node::Open(n) => n,
            _ => 1,
        };
        &self.0[pos..pos + size]
    }

    fn matches(&self, pattern: &Pattern) -> Option<SmallVec<[usize; 8]>> {
        let mut bindings = SmallVec::<[usize; 8]>::new();
        bindings.resize(pattern.variables, usize::MAX);
        let mut pos = 0;
        for op in &pattern.ops {
            match (op, self.0.get(pos)?) {
                (Op::Open, Node::Open(_)) | (Op::Close, Node::Close) => (),
                (Op::Binary(b), Node::Binary(value)) if b == value => (),
                (Op::Scalar(a), Node::Scalar(b)) if a == b => (),
                (Op::Score(score), Node::Score(value)) if score == value => (),
                (_, Node::Close) => return None,
                (Op::Bind(_) | Op::Any, _) => {
                    let span = self.span(pos);
                    if let Op::Bind(slot) = op {
                        let previous = bindings[*slot];
                        if previous != usize::MAX && self.span(previous) != span {
                            return None;
                        }
                        bindings[*slot] = pos;
                    }
                    pos += span.len();
                    continue;
                }
                _ => return None,
            }
            pos += 1;
        }
        (pos == self.0.len()).then_some(bindings)
    }
}

fn field<'a>(input: &mut &'a [u8]) -> Result<Cow<'a, [u8]>, ()> {
    let mut decoded = Vec::new();
    loop {
        let i = input.iter().position(|&b| b == 0).ok_or(())?;
        let (part, tail) = input.split_at(i);
        match tail {
            [0, 255, rest @ ..] => {
                decoded.extend_from_slice(part);
                decoded.push(0);
                *input = rest;
            }
            [0, rest @ ..] => {
                *input = rest;
                if decoded.is_empty() {
                    return Ok(Cow::Borrowed(part));
                }
                decoded.extend_from_slice(part);
                return Ok(Cow::Owned(decoded));
            }
            _ => return Err(()),
        }
    }
}

enum ScanError {
    InvalidTuple,
    WrongType,
}

trait Output {
    type Value;
    type Error: From<ScanError>;
    fn binary(&self, bytes: &[u8]) -> Result<Self::Value, Self::Error>;
    fn scalar(&self, value: &Scalar) -> Result<Self::Value, Self::Error>;
    fn score(&self, score: Score) -> Self::Value;
    fn tuple(&self, items: &[Self::Value]) -> Result<Self::Value, Self::Error>;
    fn bindings(&self, items: &[Self::Value]) -> Result<Self::Value, Self::Error>;
    fn push(&mut self, value: Self::Value) -> Result<(), Self::Error>;
    fn field(&self, bytes: &Bytes) -> Result<Self::Value, Self::Error> {
        self.binary(bytes.as_slice())
    }
}

struct Beam<'e> {
    env: Env<'e>,
    results: Results<'e>,
}

impl<'e> Output for Beam<'e> {
    type Value = Term<'e>;
    type Error = ScanError;

    fn binary(&self, bytes: &[u8]) -> Result<Term<'e>, ScanError> {
        let mut value = NewBinary::new(self.env, bytes.len());
        value.as_mut_slice().copy_from_slice(bytes);
        Ok(value.into())
    }
    fn field(&self, bytes: &Bytes) -> Result<Term<'e>, ScanError> {
        Ok(field_binary(self.env, bytes))
    }
    fn scalar(&self, value: &Scalar) -> Result<Term<'e>, ScanError> {
        value.to_term(self)
    }
    fn score(&self, score: Score) -> Term<'e> {
        encode_score(self.env, score.into_inner())
    }
    fn tuple(&self, items: &[Term<'e>]) -> Result<Term<'e>, ScanError> {
        Ok(tuple::make_tuple(self.env, items))
    }
    fn bindings(&self, items: &[Term<'e>]) -> Result<Term<'e>, ScanError> {
        Ok(items
            .iter()
            .rev()
            .fold(Term::list_new_empty(self.env), |tail, item| {
                tail.list_prepend(*item)
            }))
    }
    fn push(&mut self, value: Term<'e>) -> Result<(), ScanError> {
        self.results.push(value);
        Ok(())
    }
}

fn project<O: Output>(out: &O, nodes: &[Node]) -> Result<O::Value, O::Error> {
    let mut values = SmallVec::<[O::Value; 8]>::new();
    let mut parents = SmallVec::<[usize; 8]>::new();
    for node in nodes {
        match node {
            Node::Open(_) => parents.push(values.len()),
            Node::Close => {
                let start = parents.pop().unwrap();
                let value = out.tuple(&values[start..])?;
                values.truncate(start);
                values.push(value);
            }
            Node::Score(score) => values.push(out.score(*score)),
            Node::Binary(b) => values.push(out.binary(b)?),
            Node::Scalar(v) => values.push(out.scalar(v)?),
        }
    }
    Ok(values.pop().unwrap())
}

type ScoreBounds = (Option<Score>, Option<Score>, Option<(Score, bool)>);

enum Position {
    Start,
    Done,
    Member(Bytes),
    Score(Score, Bytes),
    Index(usize),
}

impl Position {
    fn decode(cursor: Term) -> Self {
        if cursor == atoms::nil().encode(cursor.get_env()) {
            Self::Start
        } else if let Ok(member) = cursor.decode::<Binary>() {
            Self::Member(Bytes::new(member.as_slice()))
        } else if let Ok((score, member)) = cursor.decode::<(Term, Binary)>() {
            match decode_score(score) {
                Ok(s) => Self::Score(
                    ordered_float::OrderedFloat(s),
                    Bytes::new(member.as_slice()),
                ),
                Err(_) => Self::Done,
            }
        } else {
            cursor
                .decode::<usize>()
                .map(Self::Index)
                .unwrap_or(Self::Done)
        }
    }

    fn encode<'e>(&self, env: Env<'e>) -> Term<'e> {
        match self {
            Self::Start | Self::Done => atoms::nil().encode(env),
            Self::Member(key) => field_binary(env, key),
            Self::Score(s, key) => {
                (encode_score(env, s.into_inner()), field_binary(env, key)).encode(env)
            }
            Self::Index(i) => i.encode(env),
        }
    }
}

// Resolve ranks under the read lock on every page. The saved member may
// have been deleted, so skip its rank only when the exact pair still exists.
fn score_range(
    set: &ZSet,
    (min, max, from): ScoreBounds,
    cursor: &Position,
    reverse: bool,
) -> Option<std::ops::RangeInclusive<usize>> {
    let index = &set.index;
    let boundary = |score, after| {
        let key = if after {
            ZSetIndexKey::max_score_key(score)
        } else {
            ZSetIndexKey::min_score_key(score)
        };
        index.rank(&key)
    };
    let mut lo = min.map_or(0, |s| boundary(s, false));
    let mut hi = max.map_or(index.len(), |s| boundary(s, true));
    if let Position::Score(score, member) = cursor {
        let key = ZSetIndexKey::create(*score, member.clone());
        let rank = index.rank(&key);
        if reverse {
            hi = hi.min(rank);
        } else {
            let present = rank < index.len() && index.get_index(rank) == Some(&key);
            lo = lo.max(rank + usize::from(present));
        }
    } else if let Some((score, inclusive)) = from {
        if reverse {
            hi = hi.min(boundary(score, inclusive));
        } else {
            lo = lo.max(boundary(score, !inclusive));
        }
    }
    (lo < hi).then(|| lo..=hi - 1)
}

type BeamScoreBounds<'a> = (Term<'a>, Term<'a>, Option<(Term<'a>, bool)>);

#[derive(rustler::NifMap)]
struct Query<'a> {
    kind: Kind,
    key: Option<Binary<'a>>,
    packed: bool,
    packed_value: bool,
    pattern: Term<'a>,
    object: bool,
    reverse: bool,
    scores: Option<BeamScoreBounds<'a>>,
    bounds: Term<'a>,
}

struct Plan<'a> {
    kind: Kind,
    pattern: Pattern<'a>,
    packed: bool,
    packed_value: bool,
    object: bool,
    reverse: bool,
    scores: Option<ScoreBounds>,
    filter: bool,
}

struct Page<'a, O> {
    plan: &'a Plan<'a>,
    limit: usize,
    batch: usize,
    out: O,
}

#[derive(Clone, Copy)]
enum Extra<'a> {
    None,
    Value(&'a Bytes),
    Score(Score),
}

impl<O: Output> Page<'_, O> {
    fn ordered<'a>(
        &mut self,
        rows: impl DoubleEndedIterator<Item = (&'a Bytes, Extra<'a>)>,
    ) -> Result<Position, O::Error> {
        if self.plan.reverse {
            self.scan(rows.rev(), None)
        } else {
            self.scan(rows, None)
        }
    }

    fn scan<'a>(
        &mut self,
        rows: impl Iterator<Item = (&'a Bytes, Extra<'a>)>,
        start: Option<usize>,
    ) -> Result<Position, O::Error> {
        let plan = self.plan;
        let mut count = 0;
        let mut row = Row::default();
        let mut rows = rows.peekable();
        let members = plan.pattern.range.bounds(None, false);
        for i in 1..=self.batch {
            let Some((key, extra)) = rows.next() else {
                break;
            };
            // A score seek does not constrain the member prefix. Check it
            // before skipping any literal fields in the packed member.
            let result = if plan.scores.is_some()
                && !RangeBounds::<[u8]>::contains(&members, key.as_slice())
            {
                None
            } else if !plan.packed && !plan.packed_value && !plan.filter {
                let first = self.out.field(key)?;
                Some(match extra {
                    Extra::None => first,
                    Extra::Value(v) => self.out.tuple(&[first, self.out.field(v)?])?,
                    Extra::Score(s) => self.out.tuple(&[first, self.out.score(s)])?,
                })
            } else {
                row.0.clear();
                let pair = !matches!(extra, Extra::None);
                if pair {
                    row.open();
                }
                row.column(&key.as_slice()[plan.pattern.skip..], plan.packed)
                    .map_err(|_| ScanError::InvalidTuple)?;
                match extra {
                    Extra::None => (),
                    Extra::Value(value) => row
                        .column(value.as_slice(), plan.packed_value)
                        .map_err(|_| ScanError::InvalidTuple)?,
                    Extra::Score(score) => row.0.push(Node::Score(score)),
                }
                if pair {
                    row.close(0);
                }
                match row.matches(&plan.pattern) {
                    None => None,
                    Some(_) if plan.object => Some(project(&self.out, &row.0)?),
                    Some(bindings) => {
                        let mut values = SmallVec::<[O::Value; 8]>::new();
                        for index in bindings {
                            values.push(project(&self.out, row.span(index))?);
                        }
                        Some(self.out.bindings(&values)?)
                    }
                }
            };
            if let Some(result) = result {
                self.out.push(result)?;
                count += 1;
            }
            if i == self.batch || count == self.limit {
                if rows.peek().is_none() {
                    break;
                }
                return Ok(match (start, extra) {
                    (Some(offset), _) if plan.reverse => Position::Index(offset - i),
                    (Some(offset), _) => Position::Index(offset + i),
                    (None, Extra::Score(score)) if plan.scores.is_some() => {
                        Position::Score(score, key.clone())
                    }
                    _ => Position::Member(key.clone()),
                });
            }
        }
        Ok(Position::Done)
    }

    fn read(
        &mut self,
        inner: &StorageInner,
        db: u64,
        key: Option<&[u8]>,
        cursor: &Position,
    ) -> Result<Position, O::Error> {
        let plan = self.plan;
        if matches!(cursor, Position::Done) {
            return Ok(Position::Done);
        }
        let Some(database) = inner.map.get(&db) else {
            return Ok(Position::Done);
        };
        let data = key.and_then(|k| database.get(k));
        if !matches!(plan.kind, Kind::Keys) && data.is_none() {
            return Ok(Position::Done);
        }
        let after = match cursor {
            Position::Member(b) => Some(b.as_slice()),
            _ => None,
        };
        let bounds = plan.pattern.range.bounds(after, plan.reverse);
        match (plan.kind, data) {
            (Kind::Keys, _) => self.ordered(
                database
                    .keys()
                    .range::<[u8], _>(bounds)
                    .map(|k| (k, Extra::None)),
            ),
            (Kind::Set, Some(StorageValue::Set(set))) => {
                self.ordered(set.range::<[u8], _>(bounds).map(|m| (m, Extra::None)))
            }
            (Kind::Hash, Some(StorageValue::Hash(hash))) => {
                self.ordered(hash.range(bounds).map(|(f, v)| (f, Extra::Value(v))))
            }
            (Kind::Zset, Some(StorageValue::ZSet(zset))) => {
                if let Some(scores) = plan.scores {
                    let Some(ranks) = score_range(zset, scores, cursor, plan.reverse) else {
                        return Ok(Position::Done);
                    };
                    self.ordered(zset.index.range_idx(ranks).map(|key| {
                        let (score, member) = key.unwrap_key();
                        (member, Extra::Score(*score))
                    }))
                } else {
                    self.ordered(
                        zset.entries
                            .range::<[u8], _>(bounds)
                            .map(|(m, s)| (m, Extra::Score(*s))),
                    )
                }
            }
            (Kind::List, Some(StorageValue::List(list))) => {
                let last = list.len().saturating_sub(1);
                let start = match cursor {
                    Position::Index(i) => *i,
                    Position::Start if plan.reverse => last,
                    Position::Start => 0,
                    _ => return Ok(Position::Done),
                };
                let item = |i: usize| (&list[i], Extra::None);
                if plan.reverse {
                    let end = start.saturating_add(1).min(list.len());
                    self.scan((0..end).rev().map(item), Some(end.saturating_sub(1)))
                } else {
                    self.scan((start..list.len()).map(item), Some(start))
                }
            }
            _ => Err(ScanError::WrongType.into()),
        }
    }
}

fn match_page<'a>(
    source: Source,
    db: u64,
    query: Query<'a>,
    cursor: Term<'a>,
    limits: Limits,
    wait: bool,
) -> Term<'a> {
    let Query {
        kind,
        key,
        packed,
        packed_value,
        pattern: term,
        object,
        reverse,
        scores,
        bounds,
    } = query;
    let env = term.get_env();
    let mut pattern = Pattern::compile(term);
    let filter = bounds == atoms::nil().encode(env);
    if !filter {
        pattern.range = match crate::read_commands::lex_range(Some(&bounds)) {
            Ok(range) => range,
            Err(reason) => return (atoms::error(), reason).encode(env),
        };
    } else {
        pattern.seek(kind, packed, object);
    }
    let scores = scores.map(|(min, max, from)| {
        let score = |term| decode_score(term).ok().map(ordered_float::OrderedFloat);
        (
            score(min),
            score(max),
            from.and_then(|(s, inclusive)| Some((score(s)?, inclusive))),
        )
    });
    let plan = Plan {
        kind,
        pattern,
        packed,
        packed_value,
        object,
        reverse,
        scores,
        filter,
    };
    let mut page = Page {
        plan: &plan,
        limit: limits.0.unwrap_or(usize::MAX),
        batch: limits.1.unwrap_or(usize::MAX),
        out: Beam {
            env,
            results: Results::new(),
        },
    };
    source.read(env, wait, |inner| {
        match page.read(
            inner,
            db,
            key.as_ref().map(Binary::as_slice),
            &Position::decode(cursor),
        ) {
            Ok(next) => (atoms::ok(), list(env, &page.out.results), next.encode(env)).encode(env),
            Err(ScanError::InvalidTuple) => (atoms::error(), atoms::invalid_tuple()).encode(env),
            Err(ScanError::WrongType) => (
                atoms::error(),
                "WRONGTYPE: Operation against a key holding the wrong kind of value",
            )
                .encode(env),
        }
    })
}

#[rustler::nif]
fn try_match_page<'a>(
    source: Source,
    db: u64,
    query: Query<'a>,
    cursor: Term<'a>,
    limits: Limits,
) -> Term<'a> {
    match_page(source, db, query, cursor, limits, false)
}

#[rustler::nif(schedule = "DirtyCpu")]
fn match_page_wait<'a>(
    source: Source,
    db: u64,
    query: Query<'a>,
    cursor: Term<'a>,
    limits: Limits,
) -> Term<'a> {
    match_page(source, db, query, cursor, limits, true)
}

#[test]
fn nested_match_seeks_through_literals_inside_the_second_tuple() {
    use std::ops::Bound::Excluded;

    // {{"a", "b"}, {"c", :"$1"}}
    let mut pattern = Pattern::new(vec![
        Op::Open,
        Op::Open,
        Op::Binary(Cow::Borrowed(b"a")),
        Op::Binary(Cow::Borrowed(b"b")),
        Op::Close,
        Op::Open,
        Op::Binary(Cow::Borrowed(b"c")),
        Op::Bind(1),
        Op::Close,
        Op::Close,
    ]);
    pattern.seek(Kind::Set, true, false);

    let first = b"\x05\x01a\0\x01b\0\0";
    let lower = [first.as_slice(), b"\x05\x01c\0"].concat();
    let upper = [lower.as_slice(), b"\xff"].concat();
    assert_eq!(
        pattern.range.bounds(None, false),
        (Included(lower.as_slice()), Excluded(upper.as_slice()))
    );
    assert_eq!(pattern.skip, first.len());

    let member = [lower.as_slice(), b"\x01value\0\0"].concat();
    let mut row = Row::default();
    row.column(&member[pattern.skip..], true).unwrap();
    let bindings = row.matches(&pattern).unwrap();
    assert_eq!(bindings.len(), 1);
    assert!(matches!(&row.0[bindings[0]], Node::Binary(v) if v.as_ref() == b"value"));
}
