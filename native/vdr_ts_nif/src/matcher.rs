//! Packed tuples with the same leading fields share a byte prefix. In an index
//! ordered by key or member, those tuples occupy a contiguous range. The matcher
//! uses leading literals to seek to that range. When returning only bindings,
//! it can skip decoding whole fields that the range already guarantees.
//!
//! A match cursor owns the compiled pattern, its literals and the search bounds.
//! While a page holds the read lock, decoded rows can borrow bytes from the store.
//! The cursor saves a position between reads and releases all row references.
//! Writes between pages can change subsequent results.
//!
//! The general matcher walks the pattern and the decoded row as flat sequences.
//! Opening and closing markers preserve nesting. Each opening marker in the row
//! records the size of its tuple, so a wildcard can skip a nested value in one
//! step and a repeated variable can compare the entire value.
//!
//! For patterns containing only wildcards and distinct bindings, the compiler
//! can determine the result positions in advance. Flat rows of the expected
//! arity use those positions directly. A single scalar or binary binding can
//! bypass row construction entirely.

use crate::handle::Source;
use crate::read_commands::list;
use crate::read_commands::{encode_score, field_binary, Results};
use crate::storage::types::ZSet;
use crate::storage::zset_index::ZSetIndexKey;
use crate::storage::{Bytes, LexRange, Score, StorageValue};
use crate::write_commands::decode_score;
use crate::{atoms, StorageInner};
use rustler::types::tuple;
use rustler::{Binary, Encoder, Env, NewBinary, ResourceArc, Term};
use smallvec::SmallVec;
use std::borrow::Cow;
use std::ops::Bound::{self, Excluded, Included, Unbounded};
use std::ops::RangeBounds;

mod codec;
pub(crate) mod lua;
use vdr_tuple::{pack_field, Element, Scalar};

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

impl Op<'_> {
    fn into_owned(self) -> Op<'static> {
        match self {
            Self::Binary(b) => Op::Binary(Cow::Owned(b.into_owned())),
            Self::Scalar(v) => Op::Scalar(v),
            Self::Score(s) => Op::Score(s),
            Self::Bind(i) => Op::Bind(i),
            Self::Open => Op::Open,
            Self::Close => Op::Close,
            Self::Any => Op::Any,
            Self::Never => Op::Never,
        }
    }
}

struct Pattern<'a> {
    ops: Vec<Op<'a>>,
    variables: usize,
    range: LexRange,
    skip: usize,
    projection: Projection,
}

enum Projection {
    General,
    SingleField,
    Flat(Vec<usize>),
}

impl<'a> Pattern<'a> {
    // Flatten tuples into Open, their fields in order, and Close. Push fields
    // in reverse so the stack visits them left to right. None marks a Close.
    //
    // Borrow literals until we know the plan must survive this call. The
    // prefix seek can remove some literals before we need to copy them.
    fn compile(pattern: Term<'a>) -> Self {
        let mut ops = Vec::new();
        let mut pending = vec![Some(pattern)];
        while let Some(item) = pending.pop() {
            let Some(term) = item else {
                ops.push(Op::Close);
                continue;
            };
            let op = if let Some(Ok(value)) = codec::from_term(term) {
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

    // Both front ends supply variable numbers. Assign consecutive slots in
    // numeric order so repeated variables share a slot and results follow
    // variable order even when the pattern mentions a higher number first.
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
            projection: Projection::General,
        }
    }

    // Choose a projection after seek removes the literals it can verify.
    // The remaining ops describe the suffix that project_row will decode.
    // Object queries need the entire row, including those literals.
    fn prepare(&mut self, kind: Kind, packed: bool, object: bool) {
        self.seek(kind, packed, object);
        if object {
            return;
        }
        let [Op::Open, fields @ .., Op::Close] = self.ops.as_slice() else {
            return;
        };
        if packed
            && matches!(kind, Kind::Set | Kind::Keys | Kind::List)
            && matches!(fields, [Op::Bind(0)])
        {
            self.projection = Projection::SingleField;
            return;
        }
        // The root occupies node zero. Record positions in binding order.
        // Repeated variables require the general matcher's equality checks.
        let mut positions = vec![0; self.variables];
        for (i, op) in fields.iter().enumerate() {
            match op {
                Op::Any => (),
                Op::Bind(slot) if positions[*slot] == 0 => positions[*slot] = i + 1,
                _ => return,
            }
        }
        self.projection = Projection::Flat(positions);
    }

    // Derive an exact key or a prefix range from leading literals. For hashes
    // and sorted sets, the outer Open belongs to the field/value or member/score
    // pair. Only the first column contributes bytes to the member range.
    //
    // The range can end inside a nested tuple. For {42, {"x", :_}}, use both
    // 42 and "x" to narrow the range, but skip only the bytes for 42. The
    // decoder needs the nested Open to interpret the remaining fields.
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
                Op::Scalar(value) => value
                    .pack(&mut prefix, depth != 0)
                    .expect("validated literal"),
                Op::Open => {
                    prefix.push(vdr_tuple::OPEN);
                    depth += 1;
                }
                Op::Close if depth == 0 => {
                    complete = true;
                    break;
                }
                Op::Close => {
                    prefix.push(vdr_tuple::CLOSE);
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

    // Append one column to the row. Packed bytes omit the outer tuple markers,
    // so add them here. Each parent index points to an Open whose span becomes
    // known when the decoder reaches its Close.
    fn column(&mut self, bytes: &'a [u8], packed: bool) -> Result<(), ()> {
        if !packed {
            self.0.push(Node::Binary(Cow::Borrowed(bytes)));
            return Ok(());
        }
        let root = self.open();
        let mut parents = SmallVec::<[usize; 8]>::new();
        vdr_tuple::decode(bytes, |element| match element {
            Element::Binary(b) => self.0.push(Node::Binary(b)),
            Element::Open => parents.push(self.open()),
            Element::Close => self.close(parents.pop().expect("balanced tuple")),
            Element::Scalar(value) => self.0.push(Node::Scalar(value)),
        })
        .map_err(|_| ())?;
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

    // Walk the ops and row together. A literal or delimiter consumes one node.
    // A wildcard or binding consumes one complete value, even a nested tuple.
    // Return node offsets by binding slot so projection can reuse the row.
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
        codec::to_term(value, self)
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

// Convert one binding or the whole row to an Elixir or Lua value. For nested
// tuples, each Open saves the current value count. Close replaces all values
// since that point with one tuple, leaving earlier siblings intact.
fn project<O: Output>(out: &O, nodes: &[Node]) -> Result<O::Value, O::Error> {
    match nodes {
        [Node::Score(score)] => return Ok(out.score(*score)),
        [Node::Binary(b)] => return out.binary(b),
        [Node::Scalar(v)] => return out.scalar(v),
        _ => (),
    }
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
    members: &LexRange,
    cursor: &Position,
    reverse: bool,
) -> Option<std::ops::RangeInclusive<usize>> {
    let index = &set.index;
    if min.zip(max).is_some_and(|(lo, hi)| lo > hi) {
        return None;
    }
    // Ranks form a half-open interval. Advance past an inclusive upper
    // bound or an exclusive lower bound only if the pair still exists.
    let boundary = |score, member: Bound<&Bytes>, upper| {
        let key = match member {
            Included(m) | Excluded(m) => ZSetIndexKey::create(score, m.clone()),
            Unbounded if upper => ZSetIndexKey::max_score_key(score),
            Unbounded => ZSetIndexKey::min_score_key(score),
        };
        let rank = index.rank(&key);
        let after = matches!((member, upper), (Included(_), true) | (Excluded(_), false));
        rank + usize::from(after && rank < index.len() && index.get_index(rank) == Some(&key))
    };
    let mut lo = min.map_or(0, |s| boundary(s, members.min.as_ref(), false));
    let mut hi = max.map_or(index.len(), |s| boundary(s, members.max.as_ref(), true));
    let resume = match cursor {
        Position::Score(score, member) => Some((*score, member)),
        // A literal score lets a member-ordered scan use the same index.
        Position::Member(member) => Some((min?, member)),
        _ => None,
    };
    if let Some((score, member)) = resume {
        let rank = boundary(score, Excluded(member), reverse);
        if reverse {
            hi = hi.min(rank);
        } else {
            lo = lo.max(rank);
        }
    } else if let Some((score, inclusive)) = from {
        if reverse {
            hi = hi.min(boundary(score, Unbounded, inclusive));
        } else {
            lo = lo.max(boundary(score, Unbounded, !inclusive));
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

impl Plan<'_> {
    // Within a single score the index orders rows by member. Keep `scores`
    // unchanged so member-ordered cursors still save just the member.
    fn score_bounds(&self) -> Option<ScoreBounds> {
        let [.., Op::Score(score), Op::Close] = self.pattern.ops.as_slice() else {
            return self.scores;
        };
        let (min, max, from) = self.scores.unwrap_or_default();
        Some((
            Some(min.map_or(*score, |s| s.max(*score))),
            Some(max.map_or(*score, |s| s.min(*score))),
            from,
        ))
    }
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

// Rows arrive in scan order, including one lookahead row for continuation.
#[derive(rustler::NifTaggedEnum)]
pub enum ScanRows {
    Missing,
    WrongType,
    Keys(Vec<Bytes>),
    Set(Vec<Bytes>),
    Hash(Vec<(Bytes, Bytes)>),
    Zset(Vec<(Bytes, u64)>),
    List(usize, Vec<Bytes>),
}

impl Encoder for Bytes {
    fn encode<'a>(&self, env: Env<'a>) -> Term<'a> {
        let mut bytes = NewBinary::new(env, self.len());
        bytes.as_mut_slice().copy_from_slice(self.as_slice());
        bytes.into()
    }
}

impl<'a> rustler::Decoder<'a> for Bytes {
    fn decode(term: Term<'a>) -> rustler::NifResult<Self> {
        Ok(Bytes::new(&term.decode::<Binary>()?))
    }
}

pub enum ScanSource<'a> {
    Memory(&'a StorageInner, u64),
    Rows(ScanRows),
}

impl<O: Output> Page<'_, O> {
    fn read_source(
        &mut self,
        source: ScanSource,
        key: Option<&[u8]>,
        position: &Position,
    ) -> Result<Position, O::Error> {
        let rows = match source {
            ScanSource::Memory(inner, db) => return self.read(inner, db, key, position),
            ScanSource::Rows(rows) => rows,
        };
        match (self.plan.kind, rows) {
            (_, ScanRows::Missing) => Ok(Position::Done),
            (Kind::Keys, ScanRows::Keys(rows)) | (Kind::Set, ScanRows::Set(rows)) => {
                self.scan(rows.iter().map(|k| (k, Extra::None)), None)
            }
            (Kind::List, ScanRows::List(start, rows)) => {
                self.scan(rows.iter().map(|k| (k, Extra::None)), Some(start))
            }
            (Kind::Hash, ScanRows::Hash(rows)) => {
                self.scan(rows.iter().map(|(k, v)| (k, Extra::Value(v))), None)
            }
            (Kind::Zset, ScanRows::Zset(rows)) => self.scan(
                rows.iter().map(|(k, s)| {
                    (
                        k,
                        Extra::Score(ordered_float::OrderedFloat(f64::from_bits(*s))),
                    )
                }),
                None,
            ),
            _ => Err(ScanError::WrongType.into()),
        }
    }

    // The iterator or score filter has already checked the member range.
    // Decode the suffix after the verified prefix. Ok(None) means a valid
    // row failed to match. Invalid packed data must still return an error.
    fn project_row<'a>(
        &self,
        row: &mut Row<'a>,
        key: &'a Bytes,
        extra: Extra<'a>,
    ) -> Result<Option<O::Value>, O::Error> {
        let plan = self.plan;
        let pattern = &plan.pattern;
        let bytes = key
            .as_slice()
            .get(pattern.skip..)
            .ok_or(ScanError::InvalidTuple)?;
        // A single binding can also capture a tuple. Fall through for nested
        // values or extra fields so the row decoder checks structure and arity.
        if matches!(pattern.projection, Projection::SingleField) {
            if let Some(field) =
                vdr_tuple::single_field(bytes).map_err(|_| ScanError::InvalidTuple)?
            {
                let value = match field {
                    Element::Binary(b) => self.out.binary(&b)?,
                    Element::Scalar(v) => self.out.scalar(&v)?,
                    _ => unreachable!("single fields exclude tuple delimiters"),
                };
                return self.out.bindings(&[value]).map(Some);
            }
        }

        row.0.clear();
        let pair = !matches!(extra, Extra::None);
        if pair {
            row.open();
        }
        row.column(bytes, plan.packed)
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
        let bindings;
        let positions = match &pattern.projection {
            // Precomputed offsets assume one node per field. A nested tuple
            // can occupy as many nodes as several flat fields, so check both
            // the node count and the absence of nested Open markers.
            Projection::Flat(indices)
                if row.0.len() == pattern.ops.len()
                    && !row.0[1..].iter().any(|n| matches!(n, Node::Open(_))) =>
            {
                indices.as_slice()
            }
            _ => {
                let Some(found) = row.matches(pattern) else {
                    return Ok(None);
                };
                if plan.object {
                    return project(&self.out, &row.0).map(Some);
                }
                bindings = found;
                bindings.as_slice()
            }
        };
        let mut values = SmallVec::<[O::Value; 8]>::new();
        for &index in positions {
            values.push(project(&self.out, row.span(index))?);
        }
        self.out.bindings(&values).map(Some)
    }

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

    // Stop after examining `batch` rows or returning `limit` matches. A page
    // can be empty and still have a continuation. Ordered scans resume after
    // the last examined key or score/member pair. Lists save the next index.
    //
    // A future streaming matcher could compile the remaining pattern after
    // the prefix seek into instructions that consume packed fields directly.
    // It could skip wildcards, check literals and record each binding as a
    // borrowed byte range. The ranges would live only for the current row.
    //
    // On a successful match, decode the captured fields in binding order.
    // Compare repeated bindings as bytes only when their encoding is canonical.
    // Otherwise compare decoded values with the same rules as Row::matches.
    //
    // Skipping a field would still require validating lengths, escapes and
    // nested delimiters. A mismatch must not hide a malformed trailing field.
    // Keep the row matcher as a reference for errors, nested values, score
    // comparisons and cursor positions when evaluating such a change.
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
            // Composite bounds constrain only the endpoints. Intermediate
            // scores can still contain members outside the prefix.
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
                self.project_row(&mut row, key, extra)?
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

    // Rebuild the iterator for each page under the current read lock.
    // Member order uses the pattern range and cursor together. Score order
    // uses ranks, so scan must check the member range separately.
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
                if let Some(scores) = plan.score_bounds() {
                    let Some(ranks) =
                        score_range(zset, scores, &plan.pattern.range, cursor, plan.reverse)
                    else {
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

// A cursor can outlive its creator. Only the query is shared across reads;
// each page resolves the store and receives its own position.
pub(crate) struct CompiledScan {
    key: Option<Bytes>,
    plan: Plan<'static>,
}

#[rustler::resource_impl(register = false)]
impl rustler::Resource for CompiledScan {}

fn scan_plan<'a>(query: Query<'a>) -> Result<(Option<Binary<'a>>, Plan<'a>), &'static str> {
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
    let filter = bounds == atoms::nil().encode(env);
    let pattern = if filter {
        let mut pattern = Pattern::compile(term);
        pattern.prepare(kind, packed, object);
        pattern
    } else {
        let mut pattern = Pattern::new(vec![Op::Any]);
        pattern.range = crate::read_commands::lex_range(Some(&bounds))?;
        pattern
    };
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
    Ok((key, plan))
}

// Only the key and remaining binary literals can borrow from the NIF
// environment. Move the range, binding slots and projection into the cursor.
fn persist(key: Option<Binary>, plan: Plan) -> ResourceArc<CompiledScan> {
    let pattern = Pattern {
        ops: plan.pattern.ops.into_iter().map(Op::into_owned).collect(),
        ..plan.pattern
    };
    ResourceArc::new(CompiledScan {
        key: key.map(|k| Bytes::new(k.as_slice())),
        plan: Plan { pattern, ..plan },
    })
}

#[rustler::nif]
fn compile_scan(query: Query) -> rustler::NifResult<ResourceArc<CompiledScan>> {
    let (key, plan) = scan_plan(query).map_err(|_| rustler::Error::BadArg)?;
    Ok(persist(key, plan))
}

pub fn page_bounds<'a>(
    env: Env<'a>,
    range: &crate::storage::LexRange,
    after: Option<&[u8]>,
    reverse: bool,
) -> Term<'a> {
    use std::ops::Bound::*;
    let encode = |b: std::ops::Bound<&[u8]>| match b {
        Unbounded => atoms::nil().encode(env),
        Included(k) | Excluded(k) => {
            let mut bytes = rustler::NewBinary::new(env, k.len());
            bytes.as_mut_slice().copy_from_slice(k);
            (Binary::from(bytes), matches!(b, Included(_))).encode(env)
        }
    };
    let (lo, hi) = range.bounds(after, reverse);
    (reverse, encode(lo), encode(hi)).encode(env)
}

fn window<'a>(env: Env<'a>, key: Option<Term<'a>>, plan: &Plan, cursor: &Position) -> Term<'a> {
    let after = match cursor {
        Position::Member(b) => Some(b.as_slice()),
        _ => None,
    };
    let bounds = page_bounds(env, &plan.pattern.range, after, plan.reverse);
    let Some(key) = key else { return bounds };
    let index = match cursor {
        Position::Index(i) => Some(*i),
        _ => None,
    };
    let Some((min, max, from)) = plan.score_bounds() else {
        return (key, bounds, false, index).encode(env);
    };
    let bytes = |score: Score| {
        let bits = if score.0 == 0.0 { 0 } else { score.0.to_bits() };
        (if bits >> 63 == 0 {
            bits ^ (1 << 63)
        } else {
            !bits
        })
        .to_be_bytes()
    };
    let mut range = LexRange::default();
    if let Some(s) = min {
        range.min = match plan.pattern.range.min.as_ref() {
            Unbounded => Included(Bytes::new(&bytes(s))),
            b => b.map(|m| Bytes::new(&[&bytes(s)[..], m.as_slice()].concat())),
        };
    }
    if let Some(s) = max {
        range.max = match plan.pattern.range.max.as_ref() {
            Unbounded => LexRange::prefix(&bytes(s)).max,
            b => b.map(|m| Bytes::new(&[&bytes(s)[..], m.as_slice()].concat())),
        };
    }
    let resume = match cursor {
        Position::Score(s, m) => Some((*s, m)),
        Position::Member(m) => min.map(|s| (s, m)),
        _ => None,
    };
    let pair = resume.map(|(s, m)| [&bytes(s)[..], m.as_slice()].concat());
    if pair.is_none() {
        if let Some((s, inclusive)) = from {
            let prefix = LexRange::prefix(&bytes(s));
            if plan.reverse {
                if max.is_none_or(|hi| s < hi || (s == hi && !inclusive)) {
                    range.max = if inclusive {
                        prefix.max
                    } else {
                        Excluded(Bytes::new(&bytes(s)))
                    };
                }
            } else if min.is_none_or(|lo| s > lo || (s == lo && !inclusive)) {
                range.min = if inclusive {
                    prefix.min
                } else {
                    match prefix.max {
                        Excluded(k) => Included(k),
                        b => b,
                    }
                };
            }
        }
    }
    (
        key,
        page_bounds(env, &range, pair.as_deref(), plan.reverse),
        true,
        index,
    )
        .encode(env)
}

#[rustler::nif]
fn scan_scope<'a>(
    env: Env<'a>,
    query: Term<'a>,
    cursor: Term<'a>,
) -> rustler::NifResult<(rustler::Atom, Term<'a>)> {
    let position = Position::decode(cursor);
    let bounds = if query.is_map() {
        let (key, p) =
            scan_plan(query.decode()?).map_err(|reason| rustler::Error::Term(Box::new(reason)))?;
        window(env, key.map(|k| k.encode(env)), &p, &position)
    } else {
        let compiled = query.decode::<&CompiledScan>()?;
        window(
            env,
            compiled.key.as_ref().map(|k| field_binary(env, k)),
            &compiled.plan,
            &position,
        )
    };
    Ok((atoms::ok(), bounds))
}

// One-shot scans pass a query map for the first page. Explicit match cursors
// and subsequent match pages already have a compiled resource.
fn match_page<'a>(
    source: impl FnOnce(&mut dyn FnMut(ScanSource) -> Term<'a>) -> Term<'a>,
    query: Term<'a>,
    cursor: Term<'a>,
    limits: Limits,
) -> rustler::NifResult<Term<'a>> {
    let env = cursor.get_env();
    let local = if query.is_map() {
        match scan_plan(query.decode()?) {
            Ok(pair) => Some(pair),
            Err(reason) => return Ok((atoms::error(), reason).encode(env)),
        }
    } else {
        None
    };
    let (key, plan) = if let Some((key, plan)) = &local {
        (key.as_ref().map(Binary::as_slice), plan)
    } else {
        let compiled = query.decode::<&CompiledScan>()?;
        (compiled.key.as_ref().map(Bytes::as_slice), &compiled.plan)
    };
    let mut page = Page {
        plan,
        limit: limits.0.unwrap_or(usize::MAX),
        batch: limits.1.unwrap_or(usize::MAX),
        out: Beam {
            env,
            results: Results::new(),
        },
    };
    let mut position = None;
    let result = source(
        &mut |input| match page.read_source(input, key, &Position::decode(cursor)) {
            Ok(next) => {
                position = Some(next);
                list(env, &page.out.results)
            }
            Err(ScanError::InvalidTuple) => (atoms::error(), atoms::invalid_tuple()).encode(env),
            Err(ScanError::WrongType) => (
                atoms::error(),
                "WRONGTYPE: Operation against a key holding the wrong kind of value",
            )
                .encode(env),
        },
    );
    let Some(next) = position else {
        return Ok(result);
    };
    // Release the read lock before copying a plan for the continuation.
    let query = match local {
        Some((key, plan)) if plan.filter && !matches!(next, Position::Done) => {
            persist(key, plan).encode(env)
        }
        _ => query,
    };
    Ok((atoms::ok(), result, next.encode(env), query).encode(env))
}

#[rustler::nif(schedule = "DirtyCpu")]
fn match_rows<'a>(
    rows: ScanRows,
    query: Term<'a>,
    cursor: Term<'a>,
    limits: Limits,
) -> rustler::NifResult<Term<'a>> {
    match_page(|read| read(ScanSource::Rows(rows)), query, cursor, limits)
}

#[rustler::nif]
fn try_match_page<'a>(
    source: Source,
    db: u64,
    query: Term<'a>,
    cursor: Term<'a>,
    limits: Limits,
) -> rustler::NifResult<Term<'a>> {
    match_page(
        |read| {
            source.read(cursor.get_env(), false, |inner| {
                read(ScanSource::Memory(inner, db))
            })
        },
        query,
        cursor,
        limits,
    )
}

#[rustler::nif(schedule = "DirtyCpu")]
fn match_page_wait<'a>(
    source: Source,
    db: u64,
    query: Term<'a>,
    cursor: Term<'a>,
    limits: Limits,
) -> rustler::NifResult<Term<'a>> {
    match_page(
        |read| {
            source.read(cursor.get_env(), true, |inner| {
                read(ScanSource::Memory(inner, db))
            })
        },
        query,
        cursor,
        limits,
    )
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
