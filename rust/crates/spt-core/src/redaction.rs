//! Output-only policy for configuration snapshots and public node responses.
//! Leave the live configuration intact for driver use.
use serde_json::Value;

pub const MASK: &str = "***";

/// Whether a character of somebody else could end a line, command a terminal
/// or change the direction of the text around it.
pub fn is_disruptive(c: char) -> bool {
    c.is_control()
        || matches!(c, '\u{61c}' | '\u{200e}' | '\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
}

/// Match whole keys, including HTTP names with embedded dashes.
pub fn is_credential(key: &str) -> bool {
    matches!(
        key.to_ascii_lowercase().as_str(),
        "uid"
            | "secret"
            | "token"
            | "password"
            | "authorization"
            | "proxy-authorization"
            | "cookie"
            | "set-cookie"
            | "x-amz-security-token"
            | "x-auth-token"
            | "x-api-key"
            | "x-amz-credential"
            | "x-amz-signature"
            | "awsaccesskeyid"
            | "signature"
            | "x-amz-server-side-encryption-customer-key"
            | "x-amz-copy-source-server-side-encryption-customer-key"
    )
}

pub fn mask_credentials(value: &mut Value) {
    mask(value, false);
}

/// API responses must also hide scenario source and paths.
pub fn mask_api_response(value: &mut Value) {
    mask(value, true);
}

fn mask(value: &mut Value, hide_scenario: bool) {
    match value {
        Value::Object(fields) => {
            for (key, child) in fields {
                if is_credential(key) || (hide_scenario && key.eq_ignore_ascii_case("scenario")) {
                    if !child.is_null() && child != "" {
                        *child = Value::from(MASK);
                    }
                } else {
                    mask(child, hide_scenario);
                }
            }
        }
        Value::Array(list) => list.iter_mut().for_each(|child| mask(child, hide_scenario)),
        _ => (),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn keeps_metadata_and_absent_fields_and_hides_api_scenarios() {
        let mut tree = json!({"rows":[{"Secret":null,"token":"","uid":123,
            "ToKeNs":1,"X-Api-Key":"hidden","Set-Cookie":["hidden"],
            "X-Amz-Copy-Source-Server-Side-Encryption-Customer-Key":"hidden",
            "password":{"nested":"hidden"},"Scenario":"file.js"}]});
        mask_credentials(&mut tree);
        assert_eq!(
            tree["rows"][0],
            json!({"Secret":null,"token":"","uid":"***",
            "ToKeNs":1,"X-Api-Key":"***","Set-Cookie":"***",
            "X-Amz-Copy-Source-Server-Side-Encryption-Customer-Key":"***",
            "password":"***","Scenario":"file.js"})
        );
        mask_api_response(&mut tree);
        assert_eq!(tree["rows"][0]["Scenario"], MASK);
        let previous = tree.clone();
        mask_api_response(&mut tree);
        assert_eq!(tree, previous);
    }
}
