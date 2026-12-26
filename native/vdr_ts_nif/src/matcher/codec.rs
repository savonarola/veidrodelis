use super::*;
use rustler::{Atom, BigInt, Error::BadArg, NifResult};

rustler::atoms! {
    utf8,
    float32 = "f32",
    float64 = "f64",
    uuid,
    versionstamp,
}

pub(super) fn from_term(term: Term) -> Option<NifResult<Scalar>> {
    if term.is_integer() {
        if let Ok(n) = term.decode::<i64>() {
            return Some(Ok(Scalar::Integer(n)));
        }
        return Some(
            term.decode::<BigInt>()
                .and_then(|n| Scalar::integer(n).map_err(|_| BadArg)),
        );
    }
    if let Ok(atom) = term.decode::<Atom>() {
        if atom == atoms::nil() {
            return Some(Ok(Scalar::Null));
        }
        return term.decode::<bool>().ok().map(|b| Ok(Scalar::Bool(b)));
    }
    let (tag, value) = term.decode::<(Atom, Term)>().ok()?;
    if tag == float32() || tag == float64() {
        return Some(
            decode_score(value)
                .and_then(|n| Scalar::float(n, tag == float32()).map_err(|_| BadArg)),
        );
    }
    if tag != utf8() && tag != uuid() && tag != versionstamp() {
        return None;
    }
    Some(value.decode::<Binary>().and_then(|b| {
        let bytes = b.as_slice();
        if tag == uuid() {
            Ok(Scalar::Uuid(bytes.try_into().map_err(|_| BadArg)?))
        } else if tag == versionstamp() {
            Ok(Scalar::Versionstamp(bytes.try_into().map_err(|_| BadArg)?))
        } else {
            Ok(Scalar::Utf8(
                std::str::from_utf8(bytes).map_err(|_| BadArg)?.to_owned(),
            ))
        }
    }))
}

pub(super) fn to_term<'a>(value: &Scalar, out: &Beam<'a>) -> Result<Term<'a>, ScanError> {
    let env = out.env;
    Ok(match value {
        Scalar::Null => atoms::nil().encode(env),
        Scalar::Bool(b) => b.encode(env),
        Scalar::Integer(n) => n.encode(env),
        Scalar::BigInteger(n) => match u64::try_from(n) {
            Ok(value) => value.encode(env),
            Err(_) => n.encode(env),
        },
        Scalar::Utf8(s) => (utf8(), out.binary(s.as_bytes())?).encode(env),
        Scalar::F32(bits) => {
            (float32(), encode_score(env, f32::from_bits(*bits) as f64)).encode(env)
        }
        Scalar::F64(bits) => (float64(), encode_score(env, f64::from_bits(*bits))).encode(env),
        Scalar::Uuid(b) => (uuid(), out.binary(b)?).encode(env),
        Scalar::Versionstamp(b) => (versionstamp(), out.binary(b)?).encode(env),
    })
}

#[rustler::nif]
fn tuple_pack(term: Term) -> NifResult<Binary> {
    let mut pending = vec![Some(term)];
    let mut depth = 0;
    let mut out = Vec::new();
    while let Some(item) = pending.pop() {
        let Some(value) = item else {
            depth -= 1;
            if depth != 0 {
                out.push(vdr_tuple::CLOSE);
            }
            continue;
        };
        if depth != 0 {
            if let Ok(b) = value.decode::<Binary>() {
                pack_field(&mut out, b.as_slice());
                continue;
            }
            if let Some(scalar) = from_term(value) {
                scalar?.pack(&mut out, depth > 1).map_err(|_| BadArg)?;
                continue;
            }
            out.push(vdr_tuple::OPEN);
        }
        let fields = tuple::get_tuple(value)?;
        depth += 1;
        pending.push(None);
        pending.extend(fields.into_iter().rev().map(Some));
    }
    let mut result = NewBinary::new(term.get_env(), out.len());
    result.as_mut_slice().copy_from_slice(&out);
    Ok(result.into())
}

#[rustler::nif]
fn tuple_unpack<'a>(env: Env<'a>, bytes: Binary<'a>) -> NifResult<Term<'a>> {
    let mut row = Row::default();
    row.column(bytes.as_slice(), true).map_err(|_| BadArg)?;
    project(
        &Beam {
            env,
            results: Results::new(),
        },
        &row.0,
    )
    .map_err(|_| BadArg)
}
