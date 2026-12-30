//! Binary byte counts shared by the CLI, engine and result writers.

/// The Go run command trims the argument before checking engine syntax.
pub fn parse_cli(text: &str) -> Option<u64> {
    parse_engine(text.trim())
}

/// Whole numbers only, with optional space before the unit, as the Go CLI
/// reads transfer thresholds.
pub fn parse_whole(text: &str) -> Option<u64> {
    let text = text.trim();
    let digits = text.bytes().take_while(u8::is_ascii_digit).count();
    let (number, unit) = text.split_at(digits);
    let bytes = number
        .parse::<u64>()
        .ok()?
        .checked_mul(scale(unit.trim_start())?)?;
    (bytes <= i64::MAX as u64).then_some(bytes)
}

/// Fixed sizes in Java BinarySizeFormat syntax. Fractional bytes truncate.
/// Keep integer precision even above 2^53 and never turn a positive limit into zero.
pub fn parse_engine(text: &str) -> Option<u64> {
    let end = text
        .bytes()
        .take_while(|b| b.is_ascii_digit() || *b == b'.')
        .count();
    let (number, unit) = text.split_at(end);
    let factor = scale(unit)?;
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    if whole.is_empty() && fraction.is_empty() {
        return None;
    }
    let integer = if whole.is_empty() {
        0
    } else {
        whole.parse::<u64>().ok()?
    };
    // Long multiplication from the least significant digit. Only the carry
    // crosses the decimal point. The largest intermediate is 10 * 2^60 - 1.
    let mut carry = 0;
    let mut sub_byte = false;
    for digit in fraction.bytes().rev() {
        if !digit.is_ascii_digit() {
            return None;
        }
        let product = u64::from(digit - b'0') * factor + carry;
        sub_byte |= !product.is_multiple_of(10);
        carry = product / 10;
    }
    let bytes = integer.checked_mul(factor)?.checked_add(carry)?;
    if sub_byte && (bytes == 0 || bytes == i64::MAX as u64) {
        return None;
    }
    (bytes <= i64::MAX as u64).then_some(bytes)
}

fn scale(suffix: &str) -> Option<u64> {
    if suffix.len() > 3 {
        return None;
    }
    Some(match suffix.to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kb" | "kib" => 1 << 10,
        "m" | "mb" | "mib" => 1 << 20,
        "g" | "gb" | "gib" => 1 << 30,
        "t" | "tb" | "tib" => 1 << 40,
        "p" | "pb" | "pib" => 1 << 50,
        "e" | "eb" | "eib" => 1 << 60,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn thresholds_are_whole_numbers() {
        assert_eq!(parse_whole(" 4 MiB "), Some(4 << 20));
        assert_eq!(parse_whole("0"), Some(0));
        assert_eq!(parse_whole("7EB"), Some(7 << 60));
        for invalid in ["", "MB", "1.5MB", "-1", "+1", "1 0", "8EB", "1MiBs"] {
            assert_eq!(parse_whole(invalid), None, "{invalid}");
        }
    }

    #[test]
    fn shared_binary_units_and_signed_long_bound() {
        for parse in [parse_cli, parse_engine] {
            for (n, letter) in "kmgtpe".chars().enumerate() {
                for tail in ["", "B", "iB"] {
                    assert_eq!(parse(&format!("1{letter}{tail}")), Some(1024 << (10 * n)));
                }
            }
            assert_eq!(parse("0B"), Some(0));
            assert_eq!(parse("9007199254740993"), Some(9007199254740993));
            assert_eq!(parse("9223372036854775807"), Some(i64::MAX as u64));
            for invalid in [
                "",
                "B",
                "ki",
                "4ki",
                "4Q",
                "-1",
                "+1B",
                "0x1",
                "1e3",
                "1 0",
                "9223372036854775808B",
                "8EiB",
                "16E",
                "18446744073709551616",
            ] {
                assert_eq!(parse(invalid), None, "{invalid}");
            }
        }
    }

    #[test]
    fn engine_fractions_are_exact_and_cannot_disable_a_limit() {
        for (value, expected) in [
            ("1.", 1),
            (".5K", 512),
            ("1.5MB", 1572864),
            ("1.1KiB", 1126),
            ("1.9B", 1),
            ("0.000B", 0),
            ("0.0009765625KiB", 1),
            ("0.999999999999999999999EiB", (1 << 60) - 1),
            ("9007199254740993.9B", 9007199254740993),
        ] {
            assert_eq!(parse_engine(value), Some(expected), "{value}");
            assert_eq!(parse_cli(value), Some(expected), "{value}");
        }
        for invalid in [
            ".",
            ".M",
            "1.2.3",
            "0.1B",
            ".0009KiB",
            "0.0000000000000000001EiB",
            "8.0EiB",
            "9223372036854775807.1B",
        ] {
            assert_eq!(parse_engine(invalid), None, "{invalid}");
        }
    }

    #[test]
    fn only_cli_trims_outer_whitespace() {
        assert_eq!(parse_cli(" 4KB "), Some(4096));
        assert_eq!(parse_engine(" 4KB "), None);
        for text in ["4 KiB", "4\tK"] {
            assert_eq!(parse_cli(text), None);
            assert_eq!(parse_engine(text), None);
        }
    }
}
