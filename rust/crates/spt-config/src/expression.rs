//! A bounded interpreter for initialization expressions. No JavaScript, reflection,
//! ambient environment lookup, background refresh tasks or per-operation evaluation.
use serde_json::Value;
use std::{collections::BTreeMap, sync::OnceLock, time::Instant};
use time::OffsetDateTime;

pub(super) const LIMIT: usize = 16 * 1024;
const INVALID: &str = "invalid configuration expression";
const UNSUPPORTED: &str = "unsupported configuration expression";
const TOO_LARGE: &str = "configuration expression exceeds limit";
type Result<T> = std::result::Result<T, &'static str>;

/// Default construction grants no access. Only names enumerated here can
/// reach expressions, even if the caller later updates the process environment.
#[derive(Default)]
pub(super) struct Environment(BTreeMap<&'static str, String>);

impl Environment {
    pub(super) fn local() -> Self {
        const NAMES: &[&str] = &[
            "CONCURRENCY_LEVEL",
            "COUNT_LIMIT",
            "ITEM_DATA_SIZE",
            "ITEM_INPUT_PATH",
            "ITEM_OUTPUT_PATH",
            "LOAD_STEP_ID",
            "PART_SIZE",
            "S3_BUCKET",
            "S3_PORT",
            "S3_REGION",
            "S3_SSL_ENABLED",
            "SIZE_LIMIT",
            "STEP_LIMIT_COUNT",
        ];
        let mut snapshot = Self::default();
        for &name in NAMES {
            match std::env::var(name) {
                Ok(value) if value.len() <= LIMIT => {
                    snapshot.0.insert(name, value);
                }
                Err(std::env::VarError::NotPresent) => {
                    snapshot.0.insert(name, String::new());
                }
                // Oversized and non-Unicode values fail only if referenced.
                _ => (),
            }
        }
        snapshot
    }
}

/// Whether v5 evaluates the text again and again during a step.
pub(super) fn dynamic(text: &str) -> bool {
    text.contains("${") || text.contains("#{")
}

pub(super) fn resolve(input: &str, seed: bool, env: &Environment) -> Result<Value> {
    // The shipped HTTP Date has an asynchronous refresh and a constant
    // initializer. At configuration time only its initializer is due.
    let mut rest = match input {
        "#{date:formatNowRfc1123()}%{date:formatNowRfc1123()}" => "%{date:formatNowRfc1123()}",
        _ => input,
    };
    if dynamic(rest) {
        // A later setting may still replace it. `Config::check` refuses it.
        return Ok(Value::from(rest));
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
        let mut parser = Parser(body, env);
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
    Single(f32),
    Str(String),
    Date(OffsetDateTime),
    Pattern(String),
}

// Java prints scientific notation outside [1E-3, 1E7). Render a Float
// without widening it to Double and exposing the extra binary digits.
fn decimal<T: std::fmt::Debug + std::fmt::UpperExp + Into<f64> + Copy>(f: T) -> String {
    let abs = f.into().abs();
    if abs == 0.0 || (0.001..1e7).contains(&abs) {
        return format!("{f:?}");
    }
    let mut text = format!("{f:E}");
    if !text.contains('.')
        && let Some(i) = text.find('E')
    {
        text.insert_str(i, ".0");
    }
    text
}

impl El {
    fn text(&self) -> Result<String> {
        match self {
            Self::Int(i) => Ok(i.to_string()),
            Self::Float(f) => Ok(decimal(*f)),
            Self::Single(f) => Ok(decimal(*f)),
            Self::Date(date) => date_format(*date, "EEE MMM dd HH:mm:ss zzz yyyy"),
            Self::Str(s) => Ok(s.clone()),
            _ => Err(INVALID),
        }
    }

    fn integer(&self) -> Result<i64> {
        match self {
            Self::Int(i) => Ok(*i),
            Self::Float(f) => Ok(*f as i64),
            Self::Single(f) => Ok(*f as i64),
            Self::Str(s) if s.is_empty() => Ok(0),
            Self::Str(s) => s.parse().map_err(|_| INVALID),
            _ => Err(INVALID),
        }
    }

    fn int32(&self) -> Result<i32> {
        match self {
            Self::Float(f) => Ok(*f as i32),
            Self::Single(f) => Ok(*f as i32),
            Self::Str(s) if !s.is_empty() => s.parse().map_err(|_| INVALID),
            _ => Ok(self.integer()? as i32),
        }
    }

    fn float(&self) -> Result<f64> {
        match self {
            Self::Int(i) => Ok(*i as f64),
            Self::Float(f) => Ok(*f),
            Self::Single(f) => Ok(*f as f64),
            Self::Str(s) if s.is_empty() => Ok(0.0),
            Self::Str(s) => s
                .parse::<f64>()
                .ok()
                .filter(|x| x.is_finite())
                .ok_or(INVALID),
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

    fn single(f: f32) -> Result<Self> {
        f.is_finite().then_some(Self::Single(f)).ok_or(INVALID)
    }

    fn integral_operand(&self) -> bool {
        matches!(self, Self::Int(_)) || matches!(self, Self::Str(s) if !s.contains(['.', 'e','E']))
    }

    fn binary(&self, op: u8, other: &Self) -> Result<Self> {
        if self.integral_operand() && other.integral_operand() {
            let (a, b) = (self.integer()?, other.integer()?);
            match op {
                b'+' => return Ok(Self::Int(a.wrapping_add(b))),
                b'-' => return Ok(Self::Int(a.wrapping_sub(b))),
                b'*' => return Ok(Self::Int(a.wrapping_mul(b))),
                b'%' if b != 0 => return Ok(Self::Int(a.wrapping_rem(b))),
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

struct Parser<'a>(&'a str, &'a Environment);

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
            let (op, len) = match self.0.as_bytes() {
                [b'd', b'i', b'v', ..] => (b'/', 3),
                [b'm', b'o', b'd', ..] => (b'%', 3),
                [op, ..] => (*op, 1),
                [] => break,
            };
            let prec = match op {
                b'+' | b'-' => 1,
                b'*' | b'/' | b'%' => 2,
                _ => break,
            };
            if prec < min {
                break;
            }
            self.0 = &self.0[len..];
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
            let value = self.expr(3, depth)?;
            return if value.integral_operand() {
                Ok(El::Int(value.integer()?.wrapping_neg()))
            } else {
                El::finite(-value.float()?)
            };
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
            let original = self.0;
            self.token(|c| c.is_ascii_digit() || c == '.');
            if self.0.starts_with(['e', 'E']) {
                self.0 = &self.0[1..];
                if self.0.starts_with(['+', '-']) {
                    self.0 = &self.0[1..];
                }
                self.token(|c| c.is_ascii_digit());
            }
            let number = &original[..original.len() - self.0.len()];
            return if number.contains(['.', 'e', 'E']) {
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
        let value = call(name, &args, self.1)?;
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

fn call(name: &str, args: &[El], env: &Environment) -> Result<El> {
    use El::{Date, Int, Pattern, Str};
    static START: OnceLock<Instant> = OnceLock::new();
    Ok(match (name, args) {
        ("env:get", [Str(name)]) => Str(env.0.get(name.as_str()).ok_or(UNSUPPORTED)?.clone()),
        ("time:millisSinceEpoch", []) => {
            Int((OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64)
        }
        ("time:nanos", []) => Int(START.get_or_init(Instant::now).elapsed().as_nanos() as i64),
        ("date:format", [Str(pattern)]) => Pattern(pattern.clone()),
        ("date:from", [ms]) => Date(
            OffsetDateTime::from_unix_timestamp_nanos(ms.integer()? as i128 * 1_000_000)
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
        ("int64:reverse", [x]) => Int(x.integer()?.reverse_bits()),
        ("int64:reverseBytes", [x]) => Int(x.integer()?.swap_bytes()),
        ("int64:rotateLeft", [x, n]) => Int(x.integer()?.rotate_left(n.int32()? as u32)),
        ("int64:rotateRight", [x, n]) => Int(x.integer()?.rotate_right(n.int32()? as u32)),
        ("int64:xor", [x, y]) => Int(x.integer()? ^ y.integer()?),
        ("int64:xorShift", [x]) => Int(spt_data::xor_shift(x.integer()? as u64) as i64),
        ("int64:toString" | "int64:toUnsignedString", [x, base]) => {
            let x = x.integer()?;
            let base = i64::from(base.int32()?);
            if name == "int64:toString" && x < 0 {
                Str(format!("-{}", radix(x.unsigned_abs(), base)))
            } else {
                Str(radix(x as u64, base))
            }
        }
        ("rnd.nextInt", []) => Int(fastrand::i32(..) as i64),
        ("rnd.nextInt" | "rnd.nextLong", [bound]) => {
            let n = bound.integer()?;
            if n <= 0 || (name == "rnd.nextInt" && n > i32::MAX as i64) {
                return Err(INVALID);
            }
            Int(fastrand::i64(0..n))
        }
        ("rnd.nextLong", []) => Int(fastrand::i64(..)),
        ("rnd.nextDouble", []) => El::Float(fastrand::f64()),
        ("path:random", [width, depth]) => {
            let (width, depth) = (width.integer()?, depth.integer()?);
            if !(1..=i32::MAX as i64).contains(&width) || !(1..=1024).contains(&depth) {
                return Err(INVALID);
            }
            let mut path = String::new();
            for _ in 0..fastrand::i64(1..=depth) {
                path.push_str(&radix(fastrand::u64(0..width as u64), 36));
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
        ("absInt64", [i]) => Ok(Int(i.integer()?.wrapping_abs())),
        ("absInt32", [i]) => Ok(Int(i.int32()?.wrapping_abs() as i64)),
        ("maxInt32", [x, y]) => Ok(Int(x.int32()?.max(y.int32()?) as i64)),
        ("minInt32", [x, y]) => Ok(Int(x.int32()?.min(y.int32()?) as i64)),
        ("maxInt64", [x, y]) => Ok(Int(x.integer()?.max(y.integer()?))),
        ("minInt64", [x, y]) => Ok(Int(x.integer()?.min(y.integer()?))),
        ("absFloat32", [x]) => El::single((x.float()? as f32).abs()),
        ("maxFloat32" | "minFloat32", [x, y]) => {
            let (x, y) = (x.float()? as f32, y.float()? as f32);
            // Java orders negative zero before positive zero.
            El::single(if x.total_cmp(&y).is_gt() == (name == "maxFloat32") {
                x
            } else {
                y
            })
        }
        (_, [x]) => {
            let x = x.float()?;
            El::finite(match name {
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
                "maxFloat64" | "minFloat64" => {
                    if x.total_cmp(&y).is_gt() == (name == "maxFloat64") {
                        x
                    } else {
                        y
                    }
                }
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
        if let Some(tail) = pattern.strip_prefix("''") {
            out.push('\'');
            pattern = tail;
        } else if c == '\'' {
            quoted = !quoted;
            pattern = &pattern[1..];
        } else if quoted || !c.is_ascii_alphabetic() {
            out.push(c);
            pattern = &pattern[c.len_utf8()..];
        } else {
            let tail = pattern.trim_start_matches(c);
            let width = pattern.len() - tail.len();
            let year = if date.year() > 0 {
                date.year()
            } else {
                1 - date.year()
            };
            let hour = date.hour();
            let piece = match c {
                'G' => if date.year() > 0 { "CE" } else { "BCE" }.into(),
                'y' if width == 2 => format!("{:02}", year % 100),
                'y' => format!("{year:0width$}"),
                'M' | 'L' if width >= 3 => format!("{:.3}", date.month().to_string()),
                'M' | 'L' => format!("{:0width$}", date.month() as u8),
                'd' => format!("{:0width$}", date.day()),
                'D' => format!("{:0width$}", date.ordinal()),
                'E' => format!("{:.3}", date.weekday().to_string()),
                'u' => format!("{:0width$}", date.weekday().number_from_monday()),
                'H' => format!("{hour:0width$}"),
                'K' => format!("{:0width$}", hour % 12),
                'k' => format!("{:0width$}", if hour == 0 { 24 } else { hour }),
                'h' => format!("{:0width$}", (hour + 11) % 12 + 1),
                'a' => if hour < 12 { "AM" } else { "PM" }.into(),
                'm' => format!("{:0width$}", date.minute()),
                's' => format!("{:0width$}", date.second()),
                'S' => format!("{:0width$}", date.millisecond()),
                'z' if width >= 4 => "Coordinated Universal Time".into(),
                'z' => "UTC".into(),
                'Z' => "+0000".into(),
                'X' if width <= 3 => "Z".into(),
                _ => return Err(UNSUPPORTED),
            };
            out.push_str(&piece);
            if out.len() > LIMIT {
                return Err(TOO_LARGE);
            }
            pattern = tail;
        }
    }
    if quoted {
        return Err(INVALID);
    }
    Ok(out)
}

// Formatter rounds the shortest decimal representation half up. Rounding
// the binary float directly gives the wrong answer for e.g. 1.005 at %.2f.
fn fixed_decimal(value: f64, places: usize, width: usize) -> Result<String> {
    let s = value.abs().to_string();
    let (whole, fraction) = s.split_once('.').unwrap_or((&s, ""));
    let mut digits = whole.as_bytes().to_vec();
    digits.extend(fraction.bytes().take(places));
    digits.resize(whole.len() + places, b'0');
    if fraction.as_bytes().get(places).is_some_and(|&b| b >= b'5') {
        let mut carry = true;
        for digit in digits.iter_mut().rev() {
            if *digit < b'9' {
                *digit += 1;
                carry = false;
                break;
            }
            *digit = b'0';
        }
        if carry {
            digits.insert(0, b'1');
        }
    }
    if places != 0 {
        digits.insert(digits.len() - places, b'.');
    }
    let sign = if value.is_sign_negative() { "-" } else { "" };
    let pad = width.saturating_sub(sign.len() + digits.len());
    Ok(format!(
        "{sign}{}{}",
        "0".repeat(pad),
        std::str::from_utf8(&digits).map_err(|_| INVALID)?
    ))
}

fn string_format(pattern: &str, args: &[El]) -> Result<String> {
    fn digits(chars: &mut std::iter::Peekable<std::str::Chars<'_>>) -> Result<Option<usize>> {
        let mut value = None;
        while let Some(digit) = chars.next_if(char::is_ascii_digit) {
            let n = value.unwrap_or(0) * 10 + (digit as usize - '0' as usize);
            if n > LIMIT {
                return Err(TOO_LARGE);
            }
            value = Some(n);
        }
        Ok(value)
    }

    let mut next = 0;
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
        if chars.next_if_eq(&'n').is_some() {
            out.push_str(if cfg!(windows) { "\r\n" } else { "\n" });
            continue;
        }
        let mut lookahead = chars.clone();
        let position = digits(&mut lookahead)?;
        let index = if lookahead.next_if_eq(&'$').is_some() {
            chars = lookahead;
            position.and_then(|i| i.checked_sub(1)).ok_or(INVALID)?
        } else {
            next += 1;
            next - 1
        };
        let left = chars.next_if_eq(&'-').is_some();
        let zero = chars.next_if_eq(&'0').is_some();
        let width = digits(&mut chars)?.unwrap_or(0);
        if (left && zero) || ((left || zero) && width == 0) {
            return Err(INVALID);
        }
        let precision = if chars.next_if_eq(&'.').is_some() {
            Some(digits(&mut chars)?.ok_or(INVALID)?)
        } else {
            None
        };
        let arg = args.get(index).ok_or(INVALID)?;
        let spec = chars.next().ok_or(INVALID)?;
        let text = match (spec, arg) {
            ('s' | 'S', v) if !zero => {
                let mut text = v.text()?;
                if let Some(n) = precision {
                    text = text.chars().take(n).collect();
                }
                if spec == 'S' {
                    text = text.to_uppercase();
                }
                text
            }
            ('d' | 'x' | 'X' | 'o', El::Int(i)) if precision.is_none() => {
                let pad = if zero { width } else { 0 };
                match spec {
                    'd' => format!("{i:0pad$}"),
                    'x' => format!("{i:0pad$x}"),
                    'X' => format!("{i:0pad$X}"),
                    _ => format!("{i:0pad$o}"),
                }
            }
            ('f', El::Single(_) | El::Float(_)) => {
                let pad = if zero { width } else { 0 };
                let places = precision.unwrap_or(6);
                fixed_decimal(arg.float()?, places, pad)?
            }
            _ => return Err(UNSUPPORTED),
        };
        if left {
            out.push_str(&format!("{text:<width$}"));
        } else {
            out.push_str(&format!("{text:>width$}"));
        }
        if out.len() > LIMIT {
            return Err(TOO_LARGE);
        }
    }
    Ok(out)
}
