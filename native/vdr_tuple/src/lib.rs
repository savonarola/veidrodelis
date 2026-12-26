use num_bigint::{BigInt, Sign};
use std::borrow::Cow;

#[derive(Debug)]
pub struct InvalidTuple;

pub const OPEN: u8 = 5;
pub const CLOSE: u8 = 0;

pub enum Element<'a> {
    Open,
    Close,
    Binary(Cow<'a, [u8]>),
    Scalar(Scalar),
}

// Keep float bits so matching distinguishes signed zeros and float widths.
#[derive(Debug, PartialEq)]
pub enum Scalar {
    Null,
    Bool(bool),
    Integer(i64),
    BigInteger(BigInt),
    Utf8(String),
    F32(u32),
    F64(u64),
    Uuid([u8; 16]),
    Versionstamp([u8; 12]),
}

impl Scalar {
    pub fn integer(n: BigInt) -> Result<Self, InvalidTuple> {
        if n.bits() > 255 * 8 {
            return Err(InvalidTuple);
        }
        Ok(match i64::try_from(&n) {
            Ok(value) => Self::Integer(value),
            Err(_) => Self::BigInteger(n),
        })
    }

    pub fn decimal(bytes: &[u8]) -> Result<Self, InvalidTuple> {
        if bytes.len() > 616 {
            return Err(InvalidTuple);
        }
        let n = BigInt::parse_bytes(bytes, 10).ok_or(InvalidTuple)?;
        if n.to_string().as_bytes() != bytes {
            return Err(InvalidTuple);
        }
        Self::integer(n)
    }

    pub fn float(n: f64, single: bool) -> Result<Self, InvalidTuple> {
        if single {
            let f = n as f32;
            if n.is_finite() && !f.is_finite() {
                return Err(InvalidTuple);
            }
            Ok(Self::F32(f.to_bits()))
        } else {
            Ok(Self::F64(n.to_bits()))
        }
    }

    pub fn pack(&self, out: &mut Vec<u8>, nested: bool) -> Result<(), InvalidTuple> {
        match self {
            Self::Null => {
                out.push(0);
                if nested {
                    out.push(255);
                }
            }
            Self::Bool(b) => out.push(0x26 + u8::from(*b)),
            Self::Integer(n) => {
                let magnitude = n.unsigned_abs();
                let start = (magnitude.leading_zeros() / 8) as usize;
                let len = (8 - start) as u8;
                let (tag, bits) = if *n < 0 {
                    (0x14 - len, !magnitude)
                } else {
                    (0x14 + len, magnitude)
                };
                out.push(tag);
                out.extend_from_slice(&bits.to_be_bytes()[start..]);
            }
            Self::BigInteger(n) => {
                let (sign, bytes) = n.to_bytes_be();
                let negative = sign == Sign::Minus;
                let len = u8::try_from(bytes.len()).map_err(|_| InvalidTuple)?;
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
        Ok(())
    }

    fn read(tag: u8, input: &mut &[u8]) -> Result<Self, InvalidTuple> {
        Ok(match tag {
            0 => Self::Null,
            2 => {
                Self::Utf8(String::from_utf8(field(input)?.into_owned()).map_err(|_| InvalidTuple)?)
            }
            0x14 => Self::Integer(0),
            0x0b..=0x1d => {
                let negative = tag < 0x14;
                let len = match tag {
                    0x0b => !take::<1>(input)?[0],
                    0x1d => take::<1>(input)?[0],
                    _ => tag.abs_diff(0x14),
                };
                let (bytes, rest) = input.split_at_checked(len as usize).ok_or(InvalidTuple)?;
                *input = rest;
                if bytes.is_empty() || bytes[0] == if negative { 255 } else { 0 } {
                    return Err(InvalidTuple);
                }
                let mut magnitude;
                let bytes = if negative {
                    magnitude = [0; 255];
                    for (dst, b) in magnitude.iter_mut().zip(bytes) {
                        *dst = !b;
                    }
                    &magnitude[..bytes.len()]
                } else {
                    bytes
                };
                if bytes.len() <= 8 {
                    let mut buf = [0; 8];
                    buf[8 - bytes.len()..].copy_from_slice(bytes);
                    let value = u64::from_be_bytes(buf) as i128;
                    if let Ok(n) = i64::try_from(if negative { -value } else { value }) {
                        return Ok(Self::Integer(n));
                    }
                }
                let sign = if negative { Sign::Minus } else { Sign::Plus };
                Self::BigInteger(BigInt::from_bytes_be(sign, bytes))
            }
            0x20 => Self::F32(u32::from_be_bytes(float_order(take(input)?, false))),
            0x21 => Self::F64(u64::from_be_bytes(float_order(take(input)?, false))),
            0x26 | 0x27 => Self::Bool(tag == 0x27),
            0x30 => Self::Uuid(take(input)?),
            0x33 => Self::Versionstamp(take(input)?),
            _ => return Err(InvalidTuple),
        })
    }
}

fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], InvalidTuple> {
    let (bytes, rest) = input.split_first_chunk().ok_or(InvalidTuple)?;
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

pub fn pack_field(out: &mut Vec<u8>, bytes: &[u8]) {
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

fn field<'a>(input: &mut &'a [u8]) -> Result<Cow<'a, [u8]>, InvalidTuple> {
    let mut decoded = Vec::new();
    loop {
        let i = input.iter().position(|&b| b == 0).ok_or(InvalidTuple)?;
        let (part, tail) = input.split_at(i);
        *input = &tail[1..];
        if let Some(rest) = input.strip_prefix(&[255]) {
            decoded.extend_from_slice(part);
            decoded.push(0);
            *input = rest;
        } else if decoded.is_empty() {
            return Ok(Cow::Borrowed(part));
        } else {
            decoded.extend_from_slice(part);
            return Ok(Cow::Owned(decoded));
        }
    }
}

fn leaf<'a>(tag: u8, input: &mut &'a [u8]) -> Result<Element<'a>, InvalidTuple> {
    Ok(if tag == 1 {
        Element::Binary(field(input)?)
    } else {
        Element::Scalar(Scalar::read(tag, input)?)
    })
}

/// Decode a single top-level scalar or binary. Otherwise let the caller
/// decode the full tuple, including any nested or trailing fields.
pub fn single_field(bytes: &[u8]) -> Result<Option<Element<'_>>, InvalidTuple> {
    let Some((&tag, mut rest)) = bytes.split_first() else {
        return Ok(None);
    };
    if tag == OPEN {
        return Ok(None);
    }
    let value = leaf(tag, &mut rest)?;
    Ok(rest.is_empty().then_some(value))
}

/// Visit each element without recursion. The outer tuple has no delimiters.
pub fn decode<'a>(
    mut bytes: &'a [u8],
    mut visit: impl FnMut(Element<'a>),
) -> Result<(), InvalidTuple> {
    let mut depth = 0usize;
    while let Some((&tag, rest)) = bytes.split_first() {
        bytes = rest;
        visit(match tag {
            OPEN => {
                depth += 1;
                Element::Open
            }
            CLOSE if depth != 0 => {
                if let Some(rest) = bytes.strip_prefix(&[255]) {
                    bytes = rest;
                    Element::Scalar(Scalar::Null)
                } else {
                    depth -= 1;
                    Element::Close
                }
            }
            _ => leaf(tag, &mut bytes)?,
        });
    }
    if depth != 0 {
        return Err(InvalidTuple);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_integer_boundaries() {
        let limit = BigInt::from(1) << 2040usize;
        for n in [&limit - 1u8, -&limit + 1u8] {
            let scalar = Scalar::decimal(n.to_string().as_bytes()).unwrap();
            let mut bytes = vec![];
            scalar.pack(&mut bytes, false).unwrap();
            assert_eq!(bytes.len(), 257);
            assert_eq!(bytes[0], if n < BigInt::ZERO { 0x0b } else { 0x1d });
            let mut decoded = vec![];
            decode(&bytes, |item| match item {
                Element::Scalar(value) => decoded.push(value),
                _ => panic!("expected an integer"),
            })
            .unwrap();
            assert_eq!(decoded, [scalar]);
        }
        assert!(Scalar::decimal(limit.to_string().as_bytes()).is_err());
        for value in ["", "+1", "-0", "01", "1_2", "1.0", " 3"] {
            assert!(Scalar::decimal(value.as_bytes()).is_err());
        }
    }

    #[test]
    fn nested_null_and_escaped_zero_are_distinct() {
        let mut events = Vec::new();
        decode(&[5, 0, 255, 1, 0, 255, 0, 0, 0], |e| events.push(e)).unwrap();
        assert!(matches!(events.as_slice(), [
            Element::Open, Element::Scalar(Scalar::Null), Element::Binary(b),
            Element::Close, Element::Scalar(Scalar::Null)
        ] if b.as_ref() == [0]));
        assert!(decode(&[5, 0, 255], |_| {}).is_err());
    }
}
