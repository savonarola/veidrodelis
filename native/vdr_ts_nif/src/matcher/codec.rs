use super::*;
use rustler::{Atom, BigInt, Error::BadArg, NifResult};

rustler::atoms! {
    utf8,
    float32 = "f32",
    float64 = "f64",
    uuid,
    versionstamp,
}

// Keep float bits so matching distinguishes signed zeros and float widths.
#[derive(PartialEq)]
pub(super) enum Scalar {
    Null,
    Bool(bool),
    Integer(BigInt),
    Utf8(String),
    F32(u32),
    F64(u64),
    Uuid([u8; 16]),
    Versionstamp([u8; 12]),
}

impl Scalar {
    pub(super) fn integer(n: BigInt) -> Result<Self, ()> {
        if n.bits() > 255 * 8 {
            return Err(());
        }
        Ok(Self::Integer(n))
    }

    pub(super) fn float(n: f64, single: bool) -> Result<Self, ()> {
        if single {
            let f = n as f32;
            if n.is_finite() && !f.is_finite() {
                return Err(());
            }
            Ok(Self::F32(f.to_bits()))
        } else {
            Ok(Self::F64(n.to_bits()))
        }
    }

    pub(super) fn from_term(term: Term) -> Option<Result<Self, ()>> {
        if term.is_integer() {
            return Some(
                term.decode::<BigInt>()
                    .map_err(|_| ())
                    .and_then(Self::integer),
            );
        }
        if let Ok(atom) = term.decode::<Atom>() {
            if atom == atoms::nil() {
                return Some(Ok(Self::Null));
            }
            return term.decode::<bool>().ok().map(|b| Ok(Self::Bool(b)));
        }
        let (tag, value) = term.decode::<(Atom, Term)>().ok()?;
        if tag == float32() || tag == float64() {
            return Some(
                decode_score(value)
                    .map_err(|_| ())
                    .and_then(|n| Self::float(n, tag == float32())),
            );
        }
        if tag != utf8() && tag != uuid() && tag != versionstamp() {
            return None;
        }
        Some(value.decode::<Binary>().map_err(|_| ()).and_then(|b| {
            let bytes = b.as_slice();
            if tag == uuid() {
                Ok(Self::Uuid(bytes.try_into().map_err(|_| ())?))
            } else if tag == versionstamp() {
                Ok(Self::Versionstamp(bytes.try_into().map_err(|_| ())?))
            } else {
                Ok(Self::Utf8(
                    std::str::from_utf8(bytes).map_err(|_| ())?.to_owned(),
                ))
            }
        }))
    }

    pub(super) fn to_term<'a>(&self, out: &Beam<'a>) -> Result<Term<'a>, ScanError> {
        let env = out.env;
        Ok(match self {
            Self::Null => atoms::nil().encode(env),
            Self::Bool(b) => b.encode(env),
            Self::Integer(n) => n.encode(env),
            Self::Utf8(s) => (utf8(), out.binary(s.as_bytes())?).encode(env),
            Self::F32(bits) => {
                (float32(), encode_score(env, f32::from_bits(*bits) as f64)).encode(env)
            }
            Self::F64(bits) => (float64(), encode_score(env, f64::from_bits(*bits))).encode(env),
            Self::Uuid(b) => (uuid(), out.binary(b)?).encode(env),
            Self::Versionstamp(b) => (versionstamp(), out.binary(b)?).encode(env),
        })
    }

    pub(super) fn pack(&self, out: &mut Vec<u8>, nested: bool) {
        match self {
            Self::Null => {
                out.push(0);
                if nested {
                    out.push(255);
                }
            }
            Self::Bool(b) => out.push(0x26 + u8::from(*b)),
            Self::Integer(n) => {
                if n.bits() == 0 {
                    out.push(0x14);
                    return;
                }
                let (_, bytes) = n.to_bytes_be();
                let negative = n < &BigInt::ZERO;
                let len = bytes.len() as u8;
                if len <= 8 {
                    out.push(if negative { 0x14 - len } else { 0x14 + len });
                } else if negative {
                    out.extend([0x0b, !len]);
                } else {
                    out.extend([0x1d, len]);
                }
                out.extend(bytes.into_iter().map(|b| if negative { !b } else { b }));
            }
            Self::Utf8(s) => {
                out.push(2);
                pack_string(out, s.as_bytes());
            }
            Self::F32(bits) => {
                out.push(0x20);
                out.extend(float_order(bits.to_be_bytes(), true));
            }
            Self::F64(bits) => {
                out.push(0x21);
                out.extend(float_order(bits.to_be_bytes(), true));
            }
            Self::Uuid(b) => {
                out.push(0x30);
                out.extend(b);
            }
            Self::Versionstamp(b) => {
                out.push(0x33);
                out.extend(b);
            }
        }
    }

    pub(super) fn read(tag: u8, input: &mut &[u8]) -> Result<Self, ()> {
        Ok(match tag {
            0 => Self::Null,
            2 => Self::Utf8(String::from_utf8(field(input)?.into_owned()).map_err(|_| ())?),
            0x14 => Self::Integer(BigInt::ZERO),
            0x0b..=0x1d => {
                let negative = tag < 0x14;
                let len = match tag {
                    0x0b => !take::<1>(input)?[0],
                    0x1d => take::<1>(input)?[0],
                    _ => tag.abs_diff(0x14),
                };
                let (bytes, rest) = input.split_at_checked(len as usize).ok_or(())?;
                *input = rest;
                if bytes.is_empty() || bytes[0] == if negative { 255 } else { 0 } {
                    return Err(());
                }
                // A leading sign byte turns the complemented magnitude into
                // two's complement after adding one for negative integers.
                let mut signed = [0; 256];
                signed[0] = if negative { 255 } else { 0 };
                signed[1..=bytes.len()].copy_from_slice(bytes);
                let n = BigInt::from_signed_bytes_be(&signed[..=bytes.len()]);
                Self::Integer(if negative { n + 1 } else { n })
            }
            0x20 => Self::F32(u32::from_be_bytes(float_order(take(input)?, false))),
            0x21 => Self::F64(u64::from_be_bytes(float_order(take(input)?, false))),
            0x26 | 0x27 => Self::Bool(tag == 0x27),
            0x30 => Self::Uuid(take(input)?),
            0x33 => Self::Versionstamp(take(input)?),
            _ => return Err(()),
        })
    }
}

fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], ()> {
    let (bytes, rest) = input.split_first_chunk().ok_or(())?;
    *input = rest;
    Ok(*bytes)
}

// Flip the sign bit for positives and complement every bit for negatives.
fn float_order<const N: usize>(mut bytes: [u8; N], encode: bool) -> [u8; N] {
    if (bytes[0] & 0x80 != 0) == encode {
        bytes.map(|b| !b)
    } else {
        bytes[0] ^= 0x80;
        bytes
    }
}

#[rustler::nif(schedule = "DirtyCpu")]
fn tuple_pack(term: Term) -> NifResult<Binary> {
    let mut pending = vec![Some(term)];
    let mut depth = 0;
    let mut out = Vec::new();
    while let Some(item) = pending.pop() {
        let Some(value) = item else {
            depth -= 1;
            if depth != 0 {
                out.push(0);
            }
            continue;
        };
        if depth != 0 {
            if let Ok(b) = value.decode::<Binary>() {
                pack_field(&mut out, b.as_slice());
                continue;
            }
            if let Some(scalar) = Scalar::from_term(value) {
                scalar.map_err(|_| BadArg)?.pack(&mut out, depth > 1);
                continue;
            }
            out.push(5);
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

#[rustler::nif(schedule = "DirtyCpu")]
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
