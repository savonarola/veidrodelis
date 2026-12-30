use super::*;
rustler::atoms! { sum, min, max }

pub(super) struct Range {
    pub(super) start: Vec<u8>,
    pub(super) end: Vec<u8>,
    pub(super) reverse: bool,
    pub(super) skip: u64,
    pub(super) take: u64,
}

impl Range {
    pub(super) fn new(index: &[u8]) -> Self {
        let mut end = index.to_vec();
        *end.last_mut().unwrap() += 1;
        Self {
            start: index.to_vec(),
            end,
            reverse: false,
            skip: 0,
            take: u64::MAX,
        }
    }

    fn select(index: &[u8], len: u64, a: &str, b: &str, opts: &[String]) -> NifResult<Self> {
        let mut range = Self::new(index);
        let (mut lex, mut scores, mut limit) = (false, false, None);
        let mut args = opts.iter();
        while let Some(opt) = args.next() {
            match opt.to_ascii_uppercase().as_str() {
                "BYLEX" if !scores => lex = true,
                "BYSCORE" if !lex => scores = true,
                "REV" => range.reverse = true,
                "LIMIT" => {
                    let mut next = || {
                        args.next()
                            .and_then(|v| v.parse::<i64>().ok())
                            .ok_or(Error::BadArg)
                    };
                    limit = Some((next()?, next()?));
                }
                _ => return Err(Error::BadArg),
            }
        }
        if lex || scores {
            let (a, b) = if range.reverse { (b, a) } else { (a, b) };
            for (bound, upper) in [(a, false), (b, true)] {
                let mut k = index.to_vec();
                if lex {
                    if bound == if upper { "+" } else { "-" } {
                        continue;
                    }
                    let [tag @ (b'[' | b'('), rest @ ..] = bound.as_bytes() else {
                        return Err(Error::BadArg);
                    };
                    k.extend(rest);
                    if (*tag == b'[') == upper {
                        k.push(0);
                    }
                } else {
                    let value = bound
                        .trim_start_matches('(')
                        .parse::<f64>()
                        .map_err(|_| Error::BadArg)?;
                    let code = u64::from_be_bytes(sortable(value)?)
                        + u64::from(bound.starts_with('(') != upper);
                    k.extend(code.to_be_bytes());
                }
                if upper {
                    range.end = k;
                } else {
                    range.start = k;
                }
            }
        } else {
            let (lo, hi) = bounds(
                len,
                a.parse().map_err(|_| Error::BadArg)?,
                b.parse().map_err(|_| Error::BadArg)?,
            );
            range.skip = lo;
            range.take = hi - lo;
        }
        if let Some((offset, count)) = limit {
            let offset = offset.max(0) as u64;
            range.skip = range.skip.saturating_add(offset);
            range.take = range.take.saturating_sub(offset).min(count as u64);
        }
        Ok(range)
    }
}

impl Batch<'_> {
    // Drop the indexed transaction iterator before adding output records.
    pub(super) fn walk(
        &self,
        mut range: Range,
        mut visit: impl FnMut(&[u8]) -> NifResult<()>,
    ) -> NifResult<()> {
        while range.take > 0 {
            let mut it = self.writes.raw_iterator();
            if range.reverse {
                it.seek_for_prev(&range.end);
                if it.key() == Some(range.end.as_slice()) {
                    it.prev();
                }
            } else {
                it.seek(&range.start);
            }
            let mut page = Vec::new();
            while let Some(k) = it
                .key()
                .filter(|k| *k >= range.start.as_slice() && *k < range.end.as_slice())
            {
                if range.skip > 0 {
                    range.skip -= 1;
                } else {
                    page.push(k.to_vec());
                    range.take -= 1;
                    if page.len() == 128 || range.take == 0 {
                        break;
                    }
                }
                if range.reverse {
                    it.prev();
                } else {
                    it.next();
                }
            }
            it.status().map_err(io_error)?;
            drop(it);
            for k in &page {
                visit(k)?;
            }
            if page.len() < 128 {
                break;
            }
            let last = page.pop().unwrap();
            if range.reverse {
                range.end = last;
            } else {
                range.start = last;
                range.start.push(0);
            }
        }
        Ok(())
    }

    pub(super) fn store_result(&mut self, db: u32, op: Command) -> NifResult<u64> {
        use Command::*;
        let sorted = !matches!(op, Sunionstore(..) | Sinterstore(..) | Sdiffstore(..));
        let union = matches!(op, Sunionstore(..) | Zunionstore(..));
        let difference = matches!(op, Sdiffstore(..) | Zdiffstore(..));
        let mut selection = None;
        let (dest, keys, weights, aggregate) = match op {
            Sunionstore(d, k) | Sinterstore(d, k) | Sdiffstore(d, k) | Zdiffstore(d, k) => {
                (d, k, vec![], sum())
            }
            Zunionstore(d, k, w, a) | Zinterstore(d, k, w, a) => (d, k, w, a),
            Zrangestore(d, key, a, b, opts) => {
                selection = Some((a, b, opts));
                (d, vec![key], vec![], sum())
            }
            _ => return Err(Error::BadArg),
        };
        if (!weights.is_empty() && weights.len() != keys.len())
            || ![min(), max(), sum()].contains(&aggregate)
        {
            return Err(Error::BadArg);
        }
        let mut sources = Vec::new();
        for key in keys {
            let (kind, id) = self.kind(&root(db, &key))?;
            let len = match kind {
                Kind::Missing => 0,
                Kind::Set(n) if selection.is_none() => n,
                Kind::Sorted(n) if sorted => n,
                _ => return Err(failure(wrongtype())),
            };
            let mut index = prefix(id);
            index.push(0);
            sources.push((index, len));
        }
        // The source generations remain readable until commit, including
        // when the destination also appears in the source list.
        self.replace(db, &dest, None)?;
        let name = root(db, &dest);
        let (_, id) = self.collection_id(&name)?;
        let out = prefix(id);
        let mut count = 0u64;
        for (index, len) in sources.iter().take(if union { sources.len() } else { 1 }) {
            if *len == 0 {
                continue;
            }
            let mut scan = index.clone();
            let mut ordered = false;
            let range = if let Some((a, b, opts)) = &selection {
                ordered = !opts.iter().any(|o| o.eq_ignore_ascii_case("BYLEX"));
                if ordered {
                    *scan.last_mut().unwrap() = 1;
                }
                Range::select(&scan, *len, a, b, opts)?
            } else {
                Range::new(index)
            };
            self.walk(range, |key| {
                let member = key
                    .get((scan.len() + if ordered { 8 } else { 0 })..)
                    .ok_or_else(|| failure(invalid_data()))?;
                let dst = [out.as_slice(), &[0], member].concat();
                if union && self.writes.get_pinned(&dst).map_err(io_error)?.is_some() {
                    return Ok(());
                }
                let mut result = None::<f64>;
                for (i, (p, size)) in sources.iter().enumerate() {
                    let value = if *size == 0 {
                        None
                    } else {
                        self.writes
                            .get([p.as_slice(), member].concat())
                            .map_err(io_error)?
                    };
                    if difference && i > 0 {
                        if value.is_some() {
                            return Ok(());
                        }
                        continue;
                    }
                    let Some(v) = value else {
                        if union {
                            continue;
                        }
                        return Ok(());
                    };
                    let score = if v.is_empty() { 1.0 } else { score(&v)? }
                        * weights.get(i).copied().unwrap_or(1.0);
                    let score = if score.is_nan() { 0.0 } else { score };
                    result = Some(match result {
                        None => score,
                        Some(x) if aggregate == min() => x.min(score),
                        Some(x) if aggregate == max() => x.max(score),
                        Some(x) => {
                            let sum = x + score;
                            if sum.is_nan() {
                                0.0
                            } else {
                                sum
                            }
                        }
                    });
                }
                if sorted {
                    let s = sortable(result.ok_or_else(|| failure(invalid_data()))?)?;
                    self.writes.put(dst, s).map_err(io_error)?;
                    self.writes
                        .put([out.as_slice(), &[1], &s, member].concat(), [])
                        .map_err(io_error)?;
                } else {
                    self.writes.put(dst, []).map_err(io_error)?;
                }
                count += 1;
                Ok(())
            })?;
        }
        if count > 0 {
            self.put_root(
                &name,
                id,
                &[&[if sorted { 3 } else { 2 }][..], &count.to_be_bytes()].concat(),
            )?;
        }
        Ok(count)
    }
}
