//! Which part of an object a ranged read asks for, as in `RangeReadPolicy` of
//! v5. All bytes are at offsets that fit a signed 64-bit integer.
use crate::size;
use serde_json::Value;

const LAST: u64 = i64::MAX as u64;

/// Some bytes of an object, at least one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Span {
    first: u64,
    length: u64,
}

impl Span {
    pub fn new(first: u64, length: u64) -> Option<Self> {
        let fits = length > 0 && length <= LAST && first <= LAST - (length - 1);
        fits.then_some(Self { first, length })
    }

    pub fn first(self) -> u64 {
        self.first
    }

    pub fn last(self) -> u64 {
        self.first + (self.length - 1)
    }

    pub fn length(self) -> u64 {
        self.length
    }
}

/// The settings `load.op.read.range`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Policy {
    length: u64,
    /// Without it, every read starts somewhere else.
    offset: Option<u64>,
    alignment: u64,
}

impl Policy {
    /// None if there is no size, and so no range.
    pub fn new(length: u64, offset: Option<u64>, alignment: u64) -> Result<Self, &'static str> {
        if length == 0 {
            return Err("the size has to be positive");
        }
        let alignment = alignment.max(1);
        if let Some(offset) = offset {
            Span::new(offset, length).ok_or("the end of the range exceeds 2^63-1")?;
            if !offset.is_multiple_of(alignment) {
                return Err("the offset has to be a multiple of the alignment");
            }
        }
        Ok(Self {
            length,
            offset,
            alignment,
        })
    }

    /// None without a size, which the other two settings need.
    pub fn parse(
        size: Option<&str>,
        offset: Option<&str>,
        align: Option<&str>,
    ) -> Result<Option<Self>, String> {
        let bytes = |name: &str, text: Option<&str>| {
            text.map(|text| {
                size::parse_whole(text)
                    .ok_or_else(|| format!("the {name} has to be a whole number of bytes, KiB, …"))
            })
            .transpose()
        };
        let Some(length) = bytes("size", size)? else {
            return if offset.is_some() || align.is_some() {
                Err("the offset and the alignment need a size".into())
            } else {
                Ok(None)
            };
        };
        let align = bytes("alignment", align)?.unwrap_or(1);
        Ok(Some(Self::new(length, bytes("offset", offset)?, align)?))
    }

    /// The policy of a load, whatever else its settings say.
    pub fn from_config(config: &Value) -> Result<Option<Self>, String> {
        let range = &config["load"]["op"]["read"]["range"];
        let text = |name: &str| match &range[name] {
            Value::Null => Ok(None),
            Value::String(text) => Ok(Some(text.clone())),
            Value::Number(n) => Ok(Some(n.to_string())),
            _ => Err(format!(
                "load.op.read.range.{name} requires a size in bytes"
            )),
        };
        let (size, offset, align) = (text("size")?, text("offset")?, text("align")?);
        Self::parse(size.as_deref(), offset.as_deref(), align.as_deref())
            .map_err(|reason| format!("invalid load.op.read.range: {reason}"))
    }

    pub fn length(&self) -> u64 {
        self.length
    }

    pub fn offset(&self) -> Option<u64> {
        self.offset
    }

    pub fn alignment(&self) -> u64 {
        self.alignment
    }

    /// The range for one read of an object of `size` bytes. `draw` picks a
    /// number below the one that it gets. A fixed range does not depend on the
    /// size, which can be out of date.
    pub fn select(&self, size: u64, draw: impl FnOnce(u64) -> u64) -> Result<Span, &'static str> {
        let first = match self.offset {
            Some(offset) => offset,
            None if size == 0 => return Err("the object is empty"),
            None if size < self.length => return Err("the object is smaller than the range"),
            None => match (size - self.length) / self.alignment {
                0 => 0,
                // Smaller than 2^63, because the length is not 0.
                last => draw(last + 1).min(last) * self.alignment,
            },
        };
        Span::new(first, self.length).ok_or("the range ends after 2^63-1")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::cell::Cell;

    fn policy(length: u64, offset: Option<u64>, alignment: u64) -> Policy {
        Policy::new(length, offset, alignment).unwrap()
    }

    fn never(_: u64) -> u64 {
        panic!("there is nothing to draw")
    }

    // The cases of RangeReadPolicyTest in v5.

    #[test]
    fn presence_alignment_and_sizes() {
        let parse = Policy::parse;
        assert_eq!(parse(None, None, None), Ok(None));
        assert!(parse(None, Some("0"), None).is_err());
        assert!(parse(None, None, Some("1")).is_err());
        let size = Some("64KiB");
        assert_eq!(parse(size, None, None), Ok(Some(policy(65536, None, 1))));
        assert_eq!(
            parse(size, Some("0"), None),
            Ok(Some(policy(65536, Some(0), 1)))
        );
        assert_eq!(
            parse(size, None, Some("0")),
            parse(Some("65536"), None, Some("1"))
        );
        assert_eq!(
            parse(Some(" 4 kIb "), None, None),
            Ok(Some(policy(4096, None, 1)))
        );
        let longest = Some("9223372036854775807");
        assert_eq!(parse(longest, None, None), Ok(Some(policy(LAST, None, 1))));
        for invalid in [
            "",
            " ",
            "0",
            "-1",
            "+1",
            "1.5KiB",
            "1XB",
            "8EiB",
            "9223372036854775808",
        ] {
            assert!(parse(Some(invalid), None, None).is_err(), "{invalid}");
        }
    }

    #[test]
    fn nothing_is_rounded() {
        assert!(Policy::new(0, None, 1).is_err());
        assert!(Policy::new(3, Some(4), 3).is_err());
        assert!(Policy::new(2, Some(LAST), 1).is_err());
        assert_eq!(
            policy(2, Some(3), 3).select(0, never),
            Ok(Span::new(3, 2).unwrap())
        );
    }

    #[test]
    fn every_offset_of_a_grid_is_possible() {
        let policy = policy(4, None, 3);
        let offsets = (0..4).map(|i| {
            let span = policy.select(14, |bound| {
                assert_eq!(bound, 4);
                i
            });
            span.unwrap().first()
        });
        assert_eq!(offsets.collect::<Vec<_>>(), [0, 3, 6, 9]);
    }

    #[test]
    fn without_a_choice_nothing_is_drawn() {
        for policy in [policy(10, None, 1), policy(9, None, LAST)] {
            assert_eq!(policy.select(10, never).unwrap().first(), 0);
        }
        assert_eq!(
            policy(10, None, 1).select(0, never),
            Err("the object is empty")
        );
        assert_eq!(
            policy(10, None, 1).select(9, never),
            Err("the object is smaller than the range")
        );
    }

    #[test]
    fn a_fixed_range_ignores_the_size() {
        for size in [0, 1, LAST] {
            let span = policy(64, Some(1024), 1).select(size, never).unwrap();
            assert_eq!((span.first(), span.last()), (1024, 1087));
        }
    }

    #[test]
    fn the_largest_offsets_fit() {
        let last = policy(1, None, 1).select(LAST, |bound| {
            assert_eq!(bound, LAST);
            bound - 1
        });
        assert_eq!(last.unwrap().last(), LAST - 1);
        assert_eq!(Span::new(LAST, 1).unwrap().last(), LAST);
        assert_eq!(
            policy(LAST, None, 1).select(LAST, never).unwrap().last(),
            LAST - 1
        );
        assert_eq!(Span::new(1, 0), None);
        assert_eq!(Span::new(2, LAST), None);
    }

    #[test]
    fn every_read_draws_again() {
        let draws = Cell::new(0);
        let policy = policy(2, None, 1);
        for expected in 0..2 {
            let draw = |_| draws.replace(draws.get() + 1);
            assert_eq!(policy.select(10, draw).unwrap().first(), expected);
        }
    }

    #[test]
    fn numbers_are_sizes_too() {
        let read = |range| Policy::from_config(&json!({"load":{"op":{"read":{"range":range}}}}));
        assert_eq!(
            read(json!({"size":null,"offset":null,"align":null})),
            Ok(None)
        );
        assert_eq!(
            read(json!({"size":17,"offset":"6","align":3})),
            Ok(Some(policy(17, Some(6), 3)))
        );
        assert!(read(json!({"size":1.5})).is_err());
        assert!(read(json!({"size":true})).is_err());
        assert!(read(json!({"offset":0})).is_err());
        assert_eq!(Policy::from_config(&json!({})), Ok(None));
    }
}
