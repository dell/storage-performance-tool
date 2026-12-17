//! A bounded interpreter for initialization expressions. No JavaScript, reflection,
//! host environment access, background refresh tasks or per-operation evaluation.
use serde_json::Value;
use std::{sync::OnceLock, time::Instant};
use time::OffsetDateTime;

const LIMIT: usize = 16 * 1024;
const INVALID: &str = "invalid configuration expression";
const UNSUPPORTED: &str = "unsupported configuration expression";
const TOO_LARGE: &str = "configuration expression exceeds limit";
type Result<T> = std::result::Result<T, &'static str>;

pub(super) fn resolve(input: &str, seed: bool) -> Result<Value> {
    // The shipped HTTP Date has an asynchronous refresh and a constant
    // initializer. At configuration time only its initializer is due.
    let mut rest = match input {
        "#{date:formatNowRfc1123()}%{date:formatNowRfc1123()}" => "%{date:formatNowRfc1123()}",
        _ => input,
    };
    if rest.contains("${") || rest.contains("#{") {
        return Err("unsupported dynamic configuration expression");
    }
    if !rest.contains("%{") {
        return if seed {
            rest.parse::<i64>().map(Value::from).map_err(|_| INVALID)
        } else {
            Ok(Value::from(rest))
        };
    }
    if rest.len() > LIMIT {
        return Err(TOO_LARGE);
    }
    let mut out = String::new();
    while let Some((prefix, tail)) = rest.split_once("%{") {
        let (body, suffix) = tail.split_once('}').ok_or(INVALID)?;
        let mut parser = Parser(body);
        let result = parser.expr(0, 0)?;
        if !parser.0.trim().is_empty() {
            return Err(INVALID);
        }
        if seed {
            return match result {
                El::Int(i) if prefix.is_empty() && suffix.is_empty() => Ok(Value::from(i)),
                _ => Err(INVALID),
            };
        }
        out.push_str(prefix);
        out.push_str(&result.text()?);
        if out.len() > LIMIT {
            return Err(TOO_LARGE);
        }
        rest = suffix;
    }
    out.push_str(rest);
    if out.len() > LIMIT {
        return Err(TOO_LARGE);
    }
    Ok(Value::String(out))
}

enum El {
    Int(i64),
    Float(f64),
    Str(String),
    Date(OffsetDateTime),
    Pattern(String),
}

impl El {
    fn text(&self) -> Result<String> {
        match self {
            Self::Int(i) => Ok(i.to_string()),
            Self::Float(f) => Ok(format!("{f:?}")),
            Self::Str(s) => Ok(s.clone()),
            _ => Err(INVALID),
        }
    }

    fn float(&self) -> Result<f64> {
        match self {
            Self::Int(i) => Ok(*i as f64),
            Self::Float(f) => Ok(*f),
            _ => Err(INVALID),
        }
    }

    fn finite(f: f64) -> Result<Self> {
        if f.is_finite() {
            Ok(Self::Float(f))
        } else {
            Err(INVALID)
        }
    }

    fn binary(&self, op: u8, other: &Self) -> Result<Self> {
        if let (Self::Int(a), Self::Int(b)) = (self, other) {
            match op {
                b'+' => return Ok(Self::Int(a.wrapping_add(*b))),
                b'-' => return Ok(Self::Int(a.wrapping_sub(*b))),
                b'*' => return Ok(Self::Int(a.wrapping_mul(*b))),
                b'%' if *b != 0 => return Ok(Self::Int(a.wrapping_rem(*b))),
                _ => (),
            }
        }
        let (a, b) = (self.float()?, other.float()?);
        Self::finite(match op {
            b'+' => a + b,
            b'-' => a - b,
            b'*' => a * b,
            b'/' => a / b,
            b'%' => a % b,
            _ => return Err(INVALID),
        })
    }
}

struct Parser<'a>(&'a str);

impl<'a> Parser<'a> {
    fn take(&mut self, token: &str) -> bool {
        self.0 = self.0.trim_start();
        if let Some(rest) = self.0.strip_prefix(token) {
            self.0 = rest;
            true
        } else {
            false
        }
    }

    fn expr(&mut self, min: u8, depth: usize) -> Result<El> {
        if depth > 24 {
            return Err(TOO_LARGE);
        }
        let mut left = self.atom(depth + 1)?;
        loop {
            self.0 = self.0.trim_start();
            let Some(&op) = self.0.as_bytes().first() else {
                break;
            };
            let prec = match op {
                b'+' | b'-' => 1,
                b'*' | b'/' | b'%' => 2,
                _ => break,
            };
            if prec < min {
                break;
            }
            self.0 = &self.0[1..];
            left = left.binary(op, &self.expr(prec + 1, depth + 1)?)?;
        }
        Ok(left)
    }

    fn atom(&mut self, depth: usize) -> Result<El> {
        if self.take("(") {
            let v = self.expr(0, depth)?;
            return self.take(")").then_some(v).ok_or(INVALID);
        }
        if self.take("-") {
            return El::Int(0).binary(b'-', &self.expr(3, depth)?);
        }
        let first = self.0.chars().next().ok_or(INVALID)?;
        if first == '"' || first == '\'' {
            self.0 = &self.0[1..];
            let mut s = String::new();
            let mut chars = self.0.chars();
            while let Some(c) = chars.next() {
                if c == first {
                    self.0 = chars.as_str();
                    return Ok(El::Str(s));
                }
                if c == '\\' {
                    let escape = chars.next().ok_or(INVALID)?;
                    if escape != first && escape != '\\' {
                        return Err(INVALID);
                    }
                    s.push(escape);
                } else {
                    s.push(c);
                }
            }
            return Err(INVALID);
        }
        if first.is_ascii_digit() || first == '.' {
            let number = self.token(|c| c.is_ascii_digit() || c == '.');
            return if number.contains('.') {
                El::finite(number.parse().map_err(|_| INVALID)?)
            } else {
                number.parse().map(El::Int).map_err(|_| INVALID)
            };
        }
        let name = self.token(|c| c.is_ascii_alphanumeric() || matches!(c, ':' | '.'));
        if !self.take("(") {
            return match name {
                "pi" => Ok(El::Float(std::f64::consts::PI)),
                "e" => Ok(El::Float(std::f64::consts::E)),
                "lineSep" => Ok(El::Str(if cfg!(windows) { "\r\n" } else { "\n" }.into())),
                "pathSep" => Ok(El::Str(if cfg!(windows) { ";" } else { ":" }.into())),
                _ => Err(UNSUPPORTED),
            };
        }
        let mut args = vec![];
        if !self.take(")") {
            loop {
                if args.len() >= 64 {
                    return Err(TOO_LARGE);
                }
                args.push(self.expr(0, depth)?);
                if self.take(")") {
                    break;
                }
                if !self.take(",") {
                    return Err(INVALID);
                }
            }
        }
        let value = call(name, &args)?;
        if let El::Pattern(pattern) = value {
            if !self.take(".format(") {
                return Err(INVALID);
            }
            let El::Date(date) = self.expr(0, depth)? else {
                return Err(INVALID);
            };
            if !self.take(")") {
                return Err(INVALID);
            }
            return date_format(date, &pattern).map(El::Str);
        }
        Ok(value)
    }

    fn token(&mut self, accept: impl Fn(char) -> bool) -> &'a str {
        let tail = self.0.trim_start_matches(accept);
        let token = &self.0[..self.0.len() - tail.len()];
        self.0 = tail;
        token
    }
}

fn call(name: &str, args: &[El]) -> Result<El> {
    use El::{Date, Int, Pattern, Str};
    static START: OnceLock<Instant> = OnceLock::new();
    Ok(match (name, args) {
        ("time:millisSinceEpoch", []) => {
            Int((OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64)
        }
        ("time:nanos", []) => Int(START.get_or_init(Instant::now).elapsed().as_nanos() as i64),
        ("date:format", [Str(pattern)]) => Pattern(pattern.clone()),
        ("date:from", [Int(ms)]) => Date(
            OffsetDateTime::from_unix_timestamp_nanos(*ms as i128 * 1_000_000)
                .map_err(|_| INVALID)?,
        ),
        ("date:formatNowAmazonStyle", []) => Str(date_format(
            OffsetDateTime::now_utc(),
            "yyyyMMdd'T'HHmmss'Z'",
        )?),
        ("date:formatNowIso8601", []) => Str(date_format(
            OffsetDateTime::now_utc(),
            "yyyy-MM-dd'T'HH:mm:ss,SSS",
        )?),
        ("date:formatNowRfc1123", []) => {
            let date = OffsetDateTime::now_utc();
            Str(format!(
                "{:.3}, {} {:.3} {} GMT",
                date.weekday().to_string(),
                date.day(),
                date.month().to_string(),
                date_format(date, "yyyy HH:mm:ss")?
            ))
        }
        ("int64:reverse", [Int(x)]) => Int(x.reverse_bits()),
        ("int64:reverseBytes", [Int(x)]) => Int(x.swap_bytes()),
        ("int64:rotateLeft", [Int(x), Int(n)]) => Int(x.rotate_left(*n as u32)),
        ("int64:rotateRight", [Int(x), Int(n)]) => Int(x.rotate_right(*n as u32)),
        ("int64:xor", [Int(x), Int(y)]) => Int(x ^ y),
        ("int64:xorShift", [Int(x)]) => Int(spt_data::xor_shift(*x as u64) as i64),
        ("int64:toString", [Int(x), Int(base)]) if *x < 0 => {
            Str(format!("-{}", radix(x.unsigned_abs(), *base)))
        }
        ("int64:toString" | "int64:toUnsignedString", [Int(x), Int(base)]) => {
            Str(radix(*x as u64, *base))
        }
        ("rnd.nextInt", []) => Int(fastrand::i32(..) as i64),
        ("rnd.nextInt", [Int(bound)]) if (1..=i32::MAX as i64).contains(bound) => {
            Int(fastrand::i64(0..*bound))
        }
        ("rnd.nextLong", []) => Int(fastrand::i64(..)),
        ("rnd.nextDouble", []) => El::Float(fastrand::f64()),
        ("path:random", [Int(width), Int(depth)])
            if (1..=i32::MAX as i64).contains(width) && (1..=1024).contains(depth) =>
        {
            let mut path = String::new();
            for _ in 0..fastrand::i64(1..=*depth) {
                path.push_str(&radix(fastrand::u64(0..*width as u64), 36));
                path.push('/');
            }
            Str(path)
        }
        ("string:format", [Str(pattern), rest @ ..]) => Str(string_format(pattern, rest)?),
        ("string:join", [Str(sep), rest @ ..]) => {
            let mut out = String::new();
            for (i, value) in rest.iter().enumerate() {
                if i > 0 {
                    out.push_str(sep);
                }
                out.push_str(&value.text()?);
                if out.len() > LIMIT {
                    return Err(TOO_LARGE);
                }
            }
            Str(out)
        }
        _ if name.starts_with("math:") => math(&name[5..], args)?,
        _ => return Err(UNSUPPORTED),
    })
}

fn math(name: &str, args: &[El]) -> Result<El> {
    use El::Int;
    match (name, args) {
        ("absInt64", [Int(i)]) => Ok(Int(i.wrapping_abs())),
        ("absInt32", [Int(i)]) => Ok(Int((*i as i32).wrapping_abs() as i64)),
        ("maxInt32", [Int(x), Int(y)]) => Ok(Int((*x as i32).max(*y as i32) as i64)),
        ("minInt32", [Int(x), Int(y)]) => Ok(Int((*x as i32).min(*y as i32) as i64)),
        ("maxInt64", [Int(x), Int(y)]) => Ok(Int(*x.max(y))),
        ("minInt64", [Int(x), Int(y)]) => Ok(Int(*x.min(y))),
        (_, [x]) => {
            let x = x.float()?;
            El::finite(match name {
                "absFloat32" => (x as f32).abs() as f64,
                "absFloat64" => x.abs(),
                "acos" => x.acos(),
                "asin" => x.asin(),
                "atan" => x.atan(),
                "ceil" => x.ceil(),
                "cos" => x.cos(),
                "exp" => x.exp(),
                "floor" => x.floor(),
                "log" => x.ln(),
                "log10" => x.log10(),
                "sin" => x.sin(),
                "sqrt" => x.sqrt(),
                "tan" => x.tan(),
                _ => return Err(UNSUPPORTED),
            })
        }
        (_, [x, y]) => {
            let (x, y) = (x.float()?, y.float()?);
            El::finite(match name {
                "maxFloat32" => (x as f32).max(y as f32) as f64,
                "minFloat32" => (x as f32).min(y as f32) as f64,
                "maxFloat64" => x.max(y),
                "minFloat64" => x.min(y),
                "pow" => x.powf(y),
                _ => return Err(UNSUPPORTED),
            })
        }
        _ => Err(INVALID),
    }
}

fn radix(mut x: u64, base: i64) -> String {
    let base = if (2..=36).contains(&base) {
        base as u64
    } else {
        10
    };
    let mut out = Vec::new();
    loop {
        out.push(char::from_digit((x % base) as u32, base as u32).unwrap());
        x /= base;
        if x == 0 {
            return out.into_iter().rev().collect();
        }
    }
}

fn date_format(date: OffsetDateTime, mut pattern: &str) -> Result<String> {
    let mut out = String::new();
    let mut quoted = false;
    while !pattern.is_empty() {
        let c = pattern.chars().next().unwrap();
        if c == '\'' {
            quoted = !quoted;
            pattern = &pattern[1..];
        } else if quoted || !c.is_ascii_alphabetic() {
            out.push(c);
            pattern = &pattern[c.len_utf8()..];
        } else {
            let tail = pattern.trim_start_matches(c);
            let token = &pattern[..pattern.len() - tail.len()];
            out.push_str(&match token {
                "yyyy" => format!("{:04}", date.year()),
                "yy" => format!("{:02}", date.year().rem_euclid(100)),
                "MM" => format!("{:02}", date.month() as u8),
                "dd" => format!("{:02}", date.day()),
                "HH" => format!("{:02}", date.hour()),
                "mm" => format!("{:02}", date.minute()),
                "ss" => format!("{:02}", date.second()),
                "SSS" => format!("{:03}", date.millisecond()),
                _ => return Err(UNSUPPORTED),
            });
            pattern = tail;
        }
    }
    if quoted {
        return Err(INVALID);
    }
    Ok(out)
}

fn string_format(pattern: &str, args: &[El]) -> Result<String> {
    let mut args = args.iter();
    let mut out = String::new();
    let mut chars = pattern.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '%' {
            out.push(c);
            continue;
        }
        if chars.next_if_eq(&'%').is_some() {
            out.push('%');
            continue;
        }
        let zero = chars.next_if_eq(&'0').is_some();
        let mut width = 0usize;
        while let Some(digit) = chars.next_if(char::is_ascii_digit) {
            width = width * 10 + (digit as usize - '0' as usize);
            if width > LIMIT {
                return Err(TOO_LARGE);
            }
        }
        let text = match (chars.next(), args.next().ok_or(INVALID)?) {
            (Some('s'), v) if !zero => v.text()?,
            (Some('d'), El::Int(i)) if zero => format!("{i:0width$}"),
            (Some('d'), El::Int(i)) => i.to_string(),
            (Some('x'), El::Int(i)) if zero => format!("{i:0width$x}"),
            (Some('x'), El::Int(i)) => format!("{i:x}"),
            _ => return Err(UNSUPPORTED),
        };
        out.push_str(&format!("{text:>width$}"));
        if out.len() > LIMIT {
            return Err(TOO_LARGE);
        }
    }
    Ok(out)
}
