mod api;

use api::{Reply, Request, Result};
use std::str;
use uuid::Uuid;
use vdr_tuple::{decode, pack_field, Element, Scalar, CLOSE, OPEN};

enum Mode {
    Pack,
    Unpack,
    Read,
    Write,
}

enum Argument {
    Original(usize),
    Escaped(usize),
    Packed(Vec<u8>),
}

struct Unpack {
    typed: bool,
    scores: bool,
}

fn reply_option(name: &[u8], args: &[&[u8]], words: &mut Vec<Argument>) -> Option<Unpack> {
    let keyword = |word: &Argument, token: &[u8]| matches!(word, Argument::Original(i) if args[*i].eq_ignore_ascii_case(token));
    let typed = keyword(words.last()?, b"TYPED");
    let end = words.len().checked_sub(1 + usize::from(typed))?;
    if !keyword(&words[end], b"UNPACK") {
        return None;
    }
    // Test the suffix after grouping tuples so a literal key or field can be UNPACK.
    let minimum = match name.to_ascii_lowercase().as_slice() {
        b"t.get" | b"t.mget" | b"t.hgetall" | b"t.hkeys" | b"t.hvals" | b"t.smembers"
        | b"t.lpop" | b"t.rpop" => 1,
        b"t.hget" | b"t.hmget" | b"t.lindex" => 2,
        b"t.zrange" | b"t.lrange" => 3,
        b"t.set" if words.get(2..end)?.iter().any(|w| keyword(w, b"GET")) => 3,
        _ => return None,
    };
    if end < minimum {
        return None;
    }
    words.truncate(end);
    let scores = name.eq_ignore_ascii_case(b"T.ZRANGE")
        && words[3..].iter().any(|w| keyword(w, b"WITHSCORES"));
    Some(Unpack { typed, scores })
}

fn execute(request: &mut Request, mode: Mode) -> Result<i32> {
    let args = request.args();
    if args.is_empty() {
        return Ok(request.wrong_arity());
    }
    if matches!(mode, Mode::Unpack) {
        let typed = match args.as_slice() {
            [_] => false,
            [_, flag] if flag.eq_ignore_ascii_case(b"TYPED") => true,
            [_, _] => return Err(c"ERR expected TYPED"),
            _ => return Ok(request.wrong_arity()),
        };
        unpack(request, args[0], typed)?;
        return Ok(0);
    }
    let mut transformed = transform(&args)?;
    if matches!(mode, Mode::Pack) {
        let [Argument::Packed(bytes)] = transformed.as_slice() else {
            return Err(c"ERR T.PACK expects one braced tuple");
        };
        request.reply(Reply::Bytes(bytes));
        return Ok(0);
    }
    let option = reply_option(request.command(), &args, &mut transformed);
    request.forward(transformed, matches!(mode, Mode::Write), option)
}

fn transform(args: &[&[u8]]) -> Result<Vec<Argument>> {
    let mut output = Vec::new();
    let mut bytes = Vec::new();
    let mut depth = 0usize;
    let mut iter = args.iter().copied().enumerate();
    while let Some((index, arg)) = iter.next() {
        match arg {
            b"{" => {
                if depth > 0 {
                    bytes.push(OPEN);
                }
                depth += 1;
            }
            b"}" => {
                depth = depth
                    .checked_sub(1)
                    .ok_or(c"ERR unexpected closing brace")?;
                if depth == 0 {
                    output.push(Argument::Packed(std::mem::take(&mut bytes)));
                } else {
                    bytes.push(CLOSE);
                }
            }
            b"\\" => {
                let (i, literal) = iter.next().ok_or(c"ERR missing argument after escape")?;
                if depth == 0 {
                    output.push(Argument::Escaped(i));
                } else {
                    pack_field(&mut bytes, literal);
                }
            }
            _ if depth == 0 => output.push(Argument::Original(index)),
            b":bin" => {
                let (_, literal) = iter.next().ok_or(c"ERR missing tuple marker value")?;
                pack_field(&mut bytes, literal);
            }
            [b':', ..] => {
                let value = match arg {
                    b":null" => Scalar::Null,
                    b":false" => Scalar::Bool(false),
                    b":true" => Scalar::Bool(true),
                    _ => {
                        let (_, payload) = iter.next().ok_or(c"ERR missing tuple marker value")?;
                        parse(arg, payload)?
                    }
                };
                value
                    .pack(&mut bytes, depth > 1)
                    .map_err(|_| c"ERR invalid tuple value")?;
            }
            _ => pack_field(&mut bytes, arg),
        }
    }
    if depth != 0 {
        return Err(c"ERR unclosed tuple");
    }
    Ok(output)
}

fn parse(marker: &[u8], payload: &[u8]) -> Result<Scalar> {
    match marker {
        b":utf8" => Ok(Scalar::Utf8(
            str::from_utf8(payload)
                .map_err(|_| c"ERR invalid UTF-8 tuple value")?
                .to_owned(),
        )),
        b":int" => Scalar::decimal(payload).map_err(|_| c"ERR invalid tuple integer"),
        b":f32" | b":f64" => {
            let n = match payload {
                b"nan" => f64::NAN,
                b"inf" => f64::INFINITY,
                b"-inf" => f64::NEG_INFINITY,
                _ => str::from_utf8(payload)
                    .ok()
                    .and_then(|s| s.parse::<f64>().ok())
                    .filter(|f| f.is_finite())
                    .ok_or(c"ERR invalid tuple float")?,
            };
            Scalar::float(n, marker == b":f32").map_err(|_| c"ERR tuple float out of range")
        }
        b":uuid" => {
            let id = Uuid::try_parse_ascii(payload)
                .ok()
                .filter(|_| payload.len() == 36)
                .ok_or(c"ERR invalid tuple UUID")?;
            Ok(Scalar::Uuid(id.into_bytes()))
        }
        b":versionstamp" => {
            let mut stamp = [0; 12];
            hex::decode_to_slice(payload, &mut stamp)
                .map_err(|_| c"ERR invalid tuple versionstamp")?;
            Ok(Scalar::Versionstamp(stamp))
        }
        _ => Err(c"ERR unknown tuple marker"),
    }
}

fn unpack(request: &Request, bytes: &[u8], typed: bool) -> Result<()> {
    // Validate before sending any RESP frames. A second pass streams the reply
    // without retaining a second in-memory representation of the whole tuple.
    decode(bytes, |_| {}).map_err(|_| c"ERR invalid packed tuple")?;
    let mut count = 0;
    let mut parents = Vec::new();
    request.reply(Reply::Begin);
    if typed {
        request.reply(Reply::Bytes(b"{"));
        count += 1;
    }
    decode(bytes, |element| {
        if typed {
            count += typed_element(request, element);
            return;
        }
        match element {
            Element::Open => {
                parents.push(count);
                count = 0;
                request.reply(Reply::Begin);
                return;
            }
            Element::Close => {
                request.end_array(count);
                count = parents.pop().expect("validated nesting");
            }
            Element::Binary(b) => request.reply(Reply::Bytes(&b)),
            Element::Scalar(value) => scalar_reply(request, value),
        }
        count += 1;
    })
    .map_err(|_| c"ERR invalid packed tuple")?;
    if typed {
        request.reply(Reply::Bytes(b"}"));
        count += 1;
    }
    request.end_array(count);
    Ok(())
}

fn scalar_reply(request: &Request, value: Scalar) {
    match value {
        Scalar::Null => request.reply(Reply::Null),
        Scalar::Bool(b) => request.reply(Reply::Bool(b)),
        Scalar::Integer(n) => request.reply(Reply::Integer(n)),
        Scalar::BigInteger(n) => request.reply(Reply::BigNumber(&n.to_string())),
        Scalar::Utf8(s) => request.reply(Reply::Bytes(s.as_bytes())),
        Scalar::F32(bits) => request.reply(Reply::Double(f32::from_bits(bits) as f64)),
        Scalar::F64(bits) => request.reply(Reply::Double(f64::from_bits(bits))),
        Scalar::Uuid(b) => request.reply(Reply::Bytes(Uuid::from_bytes(b).to_string().as_bytes())),
        Scalar::Versionstamp(b) => request.reply(Reply::Bytes(hex::encode(b).as_bytes())),
    }
}

fn typed_element(request: &Request, element: Element) -> usize {
    let mut count = 0;
    let mut send = |b: &[u8]| {
        request.reply(Reply::Bytes(b));
        count += 1;
    };
    match element {
        Element::Open => send(b"{"),
        Element::Close => send(b"}"),
        Element::Binary(b) => {
            if matches!(b.as_ref(), b"{" | b"}" | b"\\" | [b':', ..]) {
                send(b":bin");
            }
            send(&b);
        }
        Element::Scalar(value) => match value {
            Scalar::Null => send(b":null"),
            Scalar::Bool(b) => send(if b { b":true" } else { b":false" }),
            Scalar::Integer(n) => {
                send(b":int");
                send(n.to_string().as_bytes());
            }
            Scalar::BigInteger(n) => {
                send(b":int");
                send(n.to_string().as_bytes());
            }
            Scalar::F32(bits) => {
                send(b":f32");
                send(float_text(f32::from_bits(bits) as f64).as_bytes());
            }
            Scalar::F64(bits) => {
                send(b":f64");
                send(float_text(f64::from_bits(bits)).as_bytes());
            }
            Scalar::Utf8(s) => {
                send(b":utf8");
                send(s.as_bytes());
            }
            Scalar::Uuid(b) => {
                send(b":uuid");
                send(Uuid::from_bytes(b).to_string().as_bytes());
            }
            Scalar::Versionstamp(b) => {
                send(b":versionstamp");
                send(hex::encode(b).as_bytes());
            }
        },
    }
    count
}

fn float_text(n: f64) -> String {
    if n.is_nan() {
        "nan".into()
    } else {
        n.to_string()
    }
}
