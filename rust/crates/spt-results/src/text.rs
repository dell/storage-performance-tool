//! Numbers, wrapped lines and tables as v5 prints them.

pub(crate) const NONE: &str = "—";

const KIB: f64 = 1024.0;

pub(crate) fn width(text: &str) -> usize {
    text.chars().count()
}

/// Lines of at most `width` characters, as far as the words allow.
pub(crate) fn wrap(text: &str, width: usize) -> Vec<String> {
    let mut lines = Vec::new();
    for part in text.split('\n') {
        let mut line = String::new();
        for word in part.split_whitespace() {
            if !line.is_empty() {
                if self::width(&line) + 1 + self::width(word) > width {
                    lines.push(std::mem::take(&mut line));
                } else {
                    line.push(' ');
                }
            }
            line.push_str(word);
        }
        lines.push(line);
    }
    lines
}

/// Three significant digits or more.
pub(crate) fn number(value: f64, unit: &str) -> String {
    match value {
        0.0 => format!("0 {unit}"),
        100.0.. => format!("{value:.0} {unit}"),
        10.0.. => format!("{value:.1} {unit}"),
        _ => format!("{value:.2} {unit}"),
    }
}

pub(crate) fn percent(value: f64) -> String {
    if value.fract() == 0.0 {
        format!("{value:.0}%")
    } else {
        format!("{value:.1}%")
    }
}

pub(crate) fn bytes(count: u64) -> String {
    let value = count as f64;
    let units = [
        (KIB.powi(4), "TiB"),
        (KIB.powi(3), "GiB"),
        (KIB.powi(2), "MiB"),
        (KIB, "KiB"),
    ];
    units.iter().find(|(size, _)| value >= *size).map_or_else(
        || format!("{count} B"),
        |(size, unit)| format!("{:.2} {unit}", value / size),
    )
}

pub(crate) fn seconds(value: f64) -> String {
    /// Without the zeros at the end.
    fn short(value: f64) -> String {
        let text = format!("{value:.2}");
        text.trim_end_matches('0').trim_end_matches('.').to_owned()
    }
    match value {
        ..=0.0 => "0s".into(),
        ..1.0 => format!("{}ms", (value * 1000.0).round()),
        ..60.0 => short(value) + "s",
        _ => {
            let minutes = (value / 60.0) as u64;
            let rest = value - minutes as f64 * 60.0;
            let mut text = match minutes {
                ..60 => format!("{minutes}m"),
                _ => format!("{}h {}m", minutes / 60, minutes % 60),
            };
            if rest >= 0.01 {
                text += &format!(" {}s", short(rest));
            }
            text
        }
    }
}

pub(crate) fn plural<'a>(count: u64, one: &'a str, more: &'a str) -> &'a str {
    if count == 1 { one } else { more }
}

/// `left` columns from the first are aligned to the left.
pub(crate) fn table(headers: &[&str], left: usize, rows: &[Vec<String>]) -> String {
    let wide = |column: usize| {
        let cells = rows.iter().map(|row| width(&row[column]));
        cells.chain([width(headers[column])]).max().unwrap_or(0)
    };
    let widths: Vec<usize> = (0..headers.len()).map(wide).collect();
    let border = |start: &str, middle: &str, end: &str| {
        let parts: Vec<_> = widths.iter().map(|n| "─".repeat(n + 2)).collect();
        format!("{start}{}{end}\n", parts.join(middle))
    };
    let line = |cells: Vec<&str>| {
        let cells = cells.into_iter().zip(&widths).enumerate();
        let cells = cells.map(|(column, (cell, &n))| match column < left {
            true => format!("{cell:<n$}"),
            false => format!("{cell:>n$}"),
        });
        format!("│ {} │\n", cells.collect::<Vec<_>>().join(" │ "))
    };
    let mut text = border("┌", "┬", "┐") + &line(headers.to_vec());
    text += &border("├", "┼", "┤");
    for row in rows {
        text += &line(row.iter().map(String::as_str).collect());
    }
    text + &border("└", "┴", "┘")
}

#[test]
fn numbers_are_short() {
    let all = [0.0, 0.004, 9.99, 10.0, 99.96, 100.0, 1234.5].map(|n| number(n, "x"));
    let expected = [
        "0 x", "0.00 x", "9.99 x", "10.0 x", "100.0 x", "100 x", "1234 x",
    ];
    assert_eq!(all, expected);
    let all = [0, 1023, 1024, 1 << 20, 3 << 29, 5 << 40].map(bytes);
    let expected = [
        "0 B", "1023 B", "1.00 KiB", "1.00 MiB", "1.50 GiB", "5.00 TiB",
    ];
    assert_eq!(all, expected);
    // A damaged file can have any number.
    assert!(seconds(1e300).ends_with('s'));
    let all = [0.0, 0.0125, 1.0, 59.996, 60.0, 90.5, 3600.0, 3725.25].map(seconds);
    let expected = [
        "0s",
        "13ms",
        "1s",
        "60s",
        "1m",
        "1m 30.5s",
        "1h 0m",
        "1h 2m 5.25s",
    ];
    assert_eq!(all, expected);
    assert_eq!([0.0, 50.0, 33.333].map(percent), ["0%", "50%", "33.3%"]);
}

#[test]
fn words_are_wrapped() {
    assert_eq!(wrap("  a bb  ccc d", 5), ["a bb", "ccc d"]);
    assert_eq!(wrap("longword a\n\nb", 4), ["longword", "a", "", "b"]);
}
