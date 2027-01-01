//! The private distributed protocol carries fully resolved settings. Never run
//! command-line conversion, alias expansion or expression evaluation on receipt.
use super::{Config, Environment, NamingSeed, valid_map_key, valid_map_value};
use serde_json::Value;
use std::sync::Arc;

pub const LIMIT: usize = 1024 * 1024;
const INVALID: &str = "invalid resolved participant configuration";

impl Config {
    /// Reject host paths, recursion and unresolved identifiers before admission.
    pub fn check_participant(&self) -> Result<(), String> {
        check_scope(&self.values)
    }

    /// Serialize a prepared participant, after replacing inventory paths with
    /// transfer descriptors. The bytes may contain credentials.
    pub fn encode_participant(&self) -> Result<Vec<u8>, String> {
        self.check_participant()?;
        let mut values = self.values.clone();
        values.as_object_mut().ok_or(INVALID)?.remove("aliasing");
        let bytes = serde_json::to_vec(&values).map_err(|_| INVALID)?;
        if bytes.len() > LIMIT {
            return Err("participant configuration exceeds limit".into());
        }
        Ok(bytes)
    }

    /// Decode only for an authenticated session. Engine and driver preflight
    /// still run before a participant can acknowledge preparation.
    pub fn decode_participant(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() > LIMIT {
            return Err("participant configuration exceeds limit".into());
        }
        let mut values: Value = serde_json::from_slice(bytes).map_err(|_| INVALID)?;
        let (schema, mut defaults) = Self::embedded()?;
        if values.get("aliasing").is_some() || !values.is_object() {
            return Err(INVALID.into());
        }
        values["aliasing"] = defaults["aliasing"].take();
        // Restore the local table, never a peer-supplied alias or diagnostic.
        check_scope(&values)?;
        if !valid_tree(&schema, &defaults, &values, "") {
            return Err(INVALID.into());
        }
        let mut config = Self {
            schema: Arc::new(schema),
            values: Value::Null,
            environment: Arc::new(Environment::default()),
            seed: NamingSeed::Literal,
        };
        config.commit(values, NamingSeed::Literal)?;
        Ok(config)
    }
}

fn check_scope(v: &Value) -> Result<(), String> {
    for path in [
        "/item/input/file",
        "/item/output/file",
        "/item/data/input/file",
        "/load/op/delete/input/file",
        "/storage/auth/file",
        "/run/scenario",
    ] {
        if v.pointer(path)
            .is_some_and(|value| !value.is_null() && value != "")
        {
            return Err("participant cannot specify a host file or script".into());
        }
    }
    if v["run"]["node"] != false
        || !v["load"]["step"]["node"]["addrs"]
            .as_array()
            .is_some_and(Vec::is_empty)
        || !v["storage"]["net"]["nodeInterfaces"]
            .as_object()
            .is_some_and(serde_json::Map::is_empty)
        || !v["item"]["naming"]["seed"].is_i64()
        || v["load"]["step"]["id"]
            .as_str()
            .is_none_or(|s| super::validate_step_id(s).is_err())
    {
        return Err(INVALID.into());
    }
    Ok(())
}

fn valid_tree(schema: &Value, defaults: &Value, value: &Value, path: &str) -> bool {
    if schema.is_object() {
        let Some(fields) = value.as_object() else {
            return false;
        };
        if defaults
            .as_object()
            .is_some_and(|required| required.keys().any(|key| !fields.contains_key(key)))
        {
            return false;
        }
        return fields.iter().all(|(name, child)| {
            let Some(kind) = schema.get(name) else {
                return false;
            };
            let key = if path.is_empty() {
                name.clone()
            } else {
                format!("{path}-{name}")
            };
            valid_tree(kind, &defaults[name], child, &key)
        });
    }
    match schema.as_str() {
        Some("int") => value.as_i64().is_some_and(|v| i32::try_from(v).is_ok()),
        Some("long") => value.is_i64(),
        Some("double") => value.as_f64().is_some_and(f64::is_finite),
        Some("boolean") => value.is_boolean(),
        Some("string") => value.is_string() || value.is_null(),
        Some("any") => value.is_number() || value.is_string() || value.is_null(),
        Some("list") if path == "aliasing" => true,
        Some("list") => {
            value.is_null()
                || value.as_array().is_some_and(|list| {
                    list.iter().all(|s| {
                        s.is_string() || (path == "output-metrics-quantiles" && s.is_number())
                    })
                })
        }
        Some("map") => value.as_object().is_some_and(|map| {
            map.iter().all(|(key, val)| {
                val.as_str()
                    .is_some_and(|text| valid_map_key(path, key) && valid_map_value(path, text))
            })
        }),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    fn slice() -> Config {
        let mut config = Config::load().unwrap();
        config
            .merge(&json!({
                "load-step-id":"transfer", "item-naming-seed":42,
                "storage-auth-secret":"private-marker",
                "item-naming-prefix":"%{string:format('%s', 'key')}",
                "storage-net-http-headers-X-Test":"normal",
                "storage-net-http-uri-args-custom":"abc"
            }))
            .unwrap();
        config.for_participant(&[])
    }

    #[test]
    fn round_trip_preserves_resolved_inputs_without_evaluating_strings() {
        let input = slice();
        let bytes = input.encode_participant().unwrap();
        let mut decoded = Config::decode_participant(&bytes).unwrap();
        assert_eq!(input.values(), decoded.values());
        assert_eq!(decoded.redacted()["storage"]["auth"]["secret"], "***");
        assert!(
            decoded
                .merge(&json!({"item-naming-prefix":"%{env:get('S3_BUCKET')}"}))
                .is_err()
        );
        let mut wire: Value = serde_json::from_slice(&bytes).unwrap();
        assert!(wire.get("aliasing").is_none());
        let inert = "%{env:get('S3_SECRET_KEY')}";
        wire["item"]["naming"]["prefix"] = json!(inert);
        let decoded = Config::decode_participant(&serde_json::to_vec(&wire).unwrap()).unwrap();
        assert_eq!(
            decoded.for_step().unwrap().values()["item"]["naming"]["prefix"],
            inert
        );
    }

    #[test]
    fn rejects_unresolved_settings_without_echoing_input() {
        let wire: Value = serde_json::from_slice(&slice().encode_participant().unwrap()).unwrap();
        for (path, replacement) in [
            ("/run/scenario", json!("private-marker")),
            ("/run/node", json!(true)),
            ("/load/step/id", json!("../../private-marker")),
            ("/load/step/id", json!("a\nb")),
            ("/item/input/file", json!("/private-marker")),
            ("/item/output/file", json!("/private-marker")),
            ("/item/data/input/file", json!("/private-marker")),
            ("/storage/auth/file", json!("/private-marker")),
            ("/load/op/delete/input/file", json!("/private-marker")),
            (
                "/storage/net/http/headers",
                json!({"foo":"a\nprivate-marker"}),
            ),
            (
                "/storage/net/http/headers",
                json!({"foo bar":"private-marker"}),
            ),
            ("/load/step/node/addrs", json!(["private-marker"])),
            ("/storage/net/nodeInterfaces", json!({"entry":"auto"})),
            ("/storage/net/node/addrs", json!([{}])),
            ("/storage/driver/threads", json!(2147483648i64)),
            ("/item/naming/seed", json!("%{time:nanos()}")),
            ("/load/op/limit/count", json!("1")),
            ("/item/data", json!(null)),
            ("/storage/driver/type", json!("private-marker")),
        ] {
            let mut bad = wire.clone();
            *bad.pointer_mut(path).unwrap() = replacement;
            let error = Config::decode_participant(&serde_json::to_vec(&bad).unwrap())
                .err()
                .expect(path);
            assert!(!error.contains("private-marker"));
        }
        for key in ["aliasing", "private-marker"] {
            let mut bad = wire.clone();
            bad[key] = json!([]);
            assert!(Config::decode_participant(&serde_json::to_vec(&bad).unwrap()).is_err());
        }
        let mut bad = wire;
        bad["storage"].as_object_mut().unwrap().remove("driver");
        assert!(Config::decode_participant(&serde_json::to_vec(&bad).unwrap()).is_err());
        assert!(Config::decode_participant(&vec![b' '; LIMIT + 1]).is_err());
        let mut input = slice();
        input
            .merge(&json!({"item-input-file":"/private-marker"}))
            .unwrap();
        assert!(input.encode_participant().is_err());
    }
}
