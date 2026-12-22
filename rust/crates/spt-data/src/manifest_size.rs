//! Parse one canonical manifest record for a size scan. Keys may span
//! physical lines. Identity order and completion are separate checks.

pub const MANIFEST_HEADER: &[u8] = b"bucket,key,size,version_id\n";

/// Validate UTF-8, the four fields and their canonical representation.
/// The caller supplies the final LF, including for an empty version ID.
pub fn manifest_size(record: &[u8]) -> Option<u64> {
    let mut rest = std::str::from_utf8(record).ok()?;
    let mut size = None;
    for (index, separator) in [',', ',', ',', '\n'].into_iter().enumerate() {
        let (value, quoted) = if let Some(inner) = rest.strip_prefix('"') {
            let mut tail = inner;
            loop {
                let (_, after) = tail.split_once('"')?;
                if let Some(next) = after.strip_prefix('"') {
                    tail = next;
                } else {
                    rest = after.strip_prefix(separator)?;
                    break (&inner[..inner.len() - after.len() - 1], true);
                }
            }
        } else {
            let (value, next) = rest.split_once(separator)?;
            rest = next;
            (value, false)
        };
        // Doubled quotes inside a quoted field still require quoting.
        let bytes = value.as_bytes();
        let needs_quotes = !bytes.is_empty()
            && (bytes[0] <= b'#'
                || bytes[bytes.len() - 1] <= b' '
                || value.contains([',', '"', '\r', '\n']));
        if quoted != needs_quotes || (index < 2 && value.is_empty()) {
            return None;
        }
        if index == 2 {
            let n = value.parse::<i64>().ok()?;
            if n < 0 || n.to_string() != value {
                return None;
            }
            size = Some(n as u64);
        }
    }
    if rest.is_empty() { size } else { None }
}
