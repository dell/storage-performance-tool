//! Native engine configuration. See the crate README for resolution order and EL limits.
mod expression;
mod participant;
pub use participant::LIMIT as PARTICIPANT_BYTES;

use expression::Environment;
pub use expression::Template;

use serde_json::{Map, Value, json};
use spt_core::buckets;
use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    sync::Arc,
};

/// A step id is one portable directory component under the result root.
pub fn validate_step_id(id: &str) -> Result<(), String> {
    if id.is_empty()
        || id.len() > 180
        || id.starts_with('.')
        || id.ends_with('.')
        || !id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c))
    {
        return Err("invalid load.step.id".into());
    }
    Ok(())
}

const HEADERS: &str = "storage-net-http-headers";
const QUERY: &str = "storage-net-http-uri-args";
const SEED: &str = "item-naming-seed";
const OUTPUT: &str = "item-output-path";
const PREFIX: &str = "item-naming-prefix";
/// The settings that can be expressions. A step evaluates all but the seed
/// again and again, if they ask for that.
const EXPRESSIONS: [&str; 5] = [SEED, PREFIX, OUTPUT, HEADERS, QUERY];

/// Name, type and default under `storage.rdma`. See ADR 0012.
const NATIVE_RDMA: [(&str, &str, &str); 2] = [
    // Process budget for registered buffers. Empty selects half of memory.
    ("poolBudget", "string", ""),
    // Explicit huge pages, 2MiB or 1GiB. They must be provisioned.
    ("hugePages", "string", ""),
];

// Retain the input separately from resolved values. A literal and a
// constant expression can have the same value but different evaluation rules.
#[derive(Clone)]
enum NamingSeed {
    Default(Arc<str>),
    Expression(Arc<str>),
    Literal,
}

/// What a patch gives one setting.
#[derive(Clone, Debug, PartialEq)]
pub struct Setting {
    /// Its name in the schema, also if the patch has an alias.
    pub path: String,
    /// Only for an entry of a map.
    pub key: Option<String>,
    pub value: Value,
}

/// Where a name leads to.
struct Place<'a> {
    path: String,
    schema: &'a Value,
    /// The entry of a map, if the name goes on.
    key: Option<&'a str>,
    /// Some aliases stand for a value too.
    input: Cow<'a, Value>,
}

/// A private snapshot for one scenario step. Clones share immutable schema and expression inputs.
/// Deliberately lacks Debug and Serialize. Use redacted() for diagnostics and artifacts.
#[derive(Clone)]
pub struct Config {
    schema: Arc<Value>,
    environment: Arc<Environment>,
    values: Value,
    seed: NamingSeed,
}

impl Config {
    /// Load all embedded schemas and shipped defaults regardless of driver features.
    pub fn load() -> Result<Self, String> {
        Self::load_with(Environment::default())
    }

    /// Trusted local runs only. Enable env:get on a snapshot of the non-secret
    /// workload settings listed in the README. Never use this to seed a node.
    pub fn load_local() -> Result<Self, String> {
        Self::load_with(Environment::local())
    }

    fn embedded() -> Result<(Value, Value), String> {
        const INVALID: &str = "invalid embedded configuration";
        let (mut schema, mut values): (Value, Value) =
            serde_json::from_str(include_str!("../config.json")).map_err(|_| INVALID)?;
        // Settings of the native engine alone. The snapshot stays a copy of
        // the shipped v5 schema and defaults.
        for (key, kind, default) in NATIVE_RDMA {
            for (tree, value) in [(&mut schema, kind), (&mut values, default)] {
                tree["storage"]["rdma"]
                    .as_object_mut()
                    .ok_or(INVALID)?
                    .insert(key.into(), value.into());
            }
        }
        Ok((schema, values))
    }

    fn load_with(environment: Environment) -> Result<Self, String> {
        let (schema, mut values) = Self::embedded()?;
        let seed = match values["item"]["naming"]["seed"].as_str() {
            Some(expr) => NamingSeed::Default(Arc::from(expr)),
            None => NamingSeed::Literal,
        };
        defaults(&schema, &mut values, "", &environment)?;
        Ok(Self {
            schema: Arc::new(schema),
            environment: Arc::new(environment),
            values,
            seed,
        })
    }

    /// Each step evaluates the shipped time-dependent naming seed independently.
    /// A user-supplied seed is retained across steps for reproducible workloads.
    pub fn for_step(&self) -> Result<Self, String> {
        let mut step = self.clone();
        if let NamingSeed::Default(expr) = &self.seed {
            step.values["item"]["naming"]["seed"] = resolve(SEED, expr, &self.environment)?;
        }
        Ok(step)
    }

    /// Only the shipped seed may be replaced with distinct automatic seeds.
    pub fn uses_default_naming_seed(&self) -> bool {
        matches!(self.seed, NamingSeed::Default(_))
    }

    /// Evaluate an explicitly supplied expression for one RANDOM generator.
    /// The planner freezes these numbers on the Entry Node before dispatch.
    pub fn evaluate_explicit_seed(&self) -> Result<Option<i64>, String> {
        let NamingSeed::Expression(expr) = &self.seed else {
            return Ok(None);
        };
        resolve(SEED, expr, &self.environment)?
            .as_i64()
            .map(Some)
            .ok_or_else(|| "invalid participant naming seed".into())
    }

    /// Copy a step for the workers that joined. Both collections are replaced
    /// whole, while the ordinary setters merge maps.
    pub fn for_fleet(&self, peers: &[&str], interfaces: serde_json::Map<String, Value>) -> Self {
        let mut step = self.clone();
        step.values["load"]["step"]["node"]["addrs"] = json!(peers);
        step.values["storage"]["net"]["nodeInterfaces"] = Value::Object(interfaces);
        step
    }

    /// Copy a resolved linear step for one Engine Participant. These are true
    /// empty collections. Ordinary CLI setters merge maps and interpret an
    /// empty list as a single blank entry, which would enable recursion.
    pub fn for_participant(&self, interfaces: &[String]) -> Self {
        let mut slice = self.clone();
        // A participant receives resolved values only. A later merge must
        // never consult the Entry Node's environment or rerun its expression.
        slice.environment = Arc::new(Environment::default());
        slice.seed = NamingSeed::Literal;
        slice.values["load"]["step"]["node"]["addrs"] = json!([]);
        let net = &mut slice.values["storage"]["net"];
        net["nodeInterfaces"] = json!({});
        net["interfaces"] = json!(interfaces);
        slice
    }

    /// Apply one invocation atomically. Resolve duplicate names before parsing values.
    pub fn apply_args(&mut self, args: &[String]) -> Result<(), String> {
        let mut seen = HashSet::new();
        let mut pending = Vec::new();
        for arg in args.iter().rev() {
            let arg = arg.strip_prefix("--").ok_or("expected --option=value")?;
            let (name, value) = arg.split_once('=').unwrap_or((arg, "true"));
            if seen.insert(name) {
                pending.push((name, value));
            }
        }
        let mut next = self.values.clone();
        let mut seed = self.seed.clone();
        for (name, value) in pending.into_iter().rev() {
            self.set(&mut next, name, &Value::from(value), &mut seed)?;
        }
        self.commit(next, seed)
    }

    /// Merge a scenario .config() object. A failed merge leaves this snapshot intact.
    /// Another one may still replace what this build cannot do, so `check` has
    /// to follow the last.
    pub fn merge(&mut self, overlay: &Value) -> Result<(), String> {
        let fields = overlay.as_object().ok_or("expected configuration object")?;
        let mut next = self.values.clone();
        let mut seed = self.seed.clone();
        for (name, value) in fields {
            self.set(&mut next, name, value, &mut seed)?;
        }
        self.seed = seed;
        self.values = next;
        Ok(())
    }

    /// The same with such an object on top, and whether that has a path for new
    /// objects itself.
    pub fn with(&self, overlay: &Value) -> Result<(Self, bool), String> {
        // No setting has such a value, which merging would replace.
        const NONE: Value = Value::Bool(false);
        let mut config = self.clone();
        let given = std::mem::replace(config.output_path(), NONE);
        config.merge(overlay)?;
        let path = config.output_path();
        let own = *path != NONE;
        if !own {
            *path = given;
        }
        Ok((config, own))
    }

    fn output_path(&mut self) -> &mut Value {
        &mut self.values["item"]["output"]["path"]
    }

    /// Unmasked typed values for engine use only.
    pub fn values(&self) -> &Value {
        &self.values
    }

    /// All base and extension options, including retired drivers' settings.
    pub fn schema(&self) -> &Value {
        &self.schema
    }

    /// Detached, masked snapshot for reporting.
    pub fn redacted(&self) -> Value {
        let mut copy = self.values.clone();
        spt_core::redaction::mask_credentials(&mut copy);
        copy
    }

    /// Evaluate the expressions in the path of a step that creates objects.
    /// As in v5, each step does so once all of its settings are known. The
    /// loads that share a path also share what its texts gave, in `known`.
    ///
    /// In S3, the expression before the first slash has to give the name of a
    /// bucket. Otherwise a directory of the objects would take its place.
    /// Nobody needs it if a list names the buckets.
    pub fn settle_output(&mut self, known: &mut HashMap<String, String>) -> Result<(), String> {
        let path = self.settled_output(|text, environment| {
            if let Some(known) = known.get(text) {
                return Ok(known.clone());
            }
            let value = evaluate(OUTPUT, text, environment)?;
            let value = value.as_str().unwrap_or_default().to_owned();
            known.insert(text.to_owned(), value.clone());
            Ok(value)
        })?;
        if let Some(path) = path {
            *self.output_path() = path.into();
        }
        Ok(())
    }

    /// The same for a step or load that creates nothing itself. It only has
    /// what the texts gave others.
    pub fn share_output(&mut self, known: &HashMap<String, String>) {
        let path = self.settled_output(|text, _| known.get(text).cloned().ok_or_else(String::new));
        if let Ok(Some(path)) = path {
            *self.output_path() = path.into();
        }
    }

    /// The path with what `give` has for each of its texts, if it needs that.
    fn settled_output(
        &self,
        mut give: impl FnMut(&str, &Environment) -> Result<String, String>,
    ) -> Result<Option<String>, String> {
        let path = self.values["item"]["output"]["path"].as_str();
        let Some(path) = path.filter(|path| path.contains("%{")) else {
            return Ok(None);
        };
        if path.len() > expression::LIMIT {
            return Err(format!("expression too large in {OUTPUT}"));
        }
        let mut give = |text: &str| give(text, &self.environment);
        let s3 = spt_core::uses_s3(&self.values);
        let names = self.values["storage"]["targetBucket"]["names"].as_array();
        let listed = names.and_then(|names| names.first()).and_then(text);
        let listed = listed.filter(|name| s3 && !name.is_empty());
        let plain = match path.strip_prefix('/') {
            // As in v5, a single name takes the place of an empty one too.
            Some(plain) if listed.is_some() && names.is_some_and(|n| n.len() == 1) => plain,
            _ => path.trim_start_matches('/'),
        };
        let (bucket, rest) = match plain.as_bytes().first() {
            Some(b'/') => ("", plain),
            _ => buckets::divide(plain),
        };
        let mut slashes = &path[..path.len() - plain.len()];
        let name = match listed {
            _ if !bucket.contains("%{") => bucket.to_owned(),
            Some(name) => name,
            None => {
                let name = give(bucket)?;
                if s3 {
                    if name.is_empty() || name.contains('/') || buckets::is_dynamic(&name) {
                        return Err("the initialization expression in the bucket segment of item.output.path must yield one bucket name".into());
                    }
                    if slashes.is_empty() {
                        slashes = "/";
                    }
                }
                name
            }
        };
        Ok(Some(format!("{slashes}{name}{}", give(rest)?)))
    }

    fn commit(&mut self, next: Value, seed: NamingSeed) -> Result<(), String> {
        check(&next)?;
        self.seed = seed;
        self.values = next;
        Ok(())
    }

    /// Whether this build has the driver of these settings, and can evaluate
    /// all their expressions.
    pub fn check(&self) -> Result<(), String> {
        check(&self.values)
    }

    /// The settings that such an object names, with the values as they are
    /// there. Later ones replace earlier ones.
    pub fn settings(&self, patch: &Value) -> Result<Vec<Setting>, String> {
        let mut all = Vec::new();
        let fields = patch.as_object().ok_or("expected configuration object")?;
        for (name, value) in fields {
            self.list(name, value, &mut all)?;
        }
        Ok(all)
    }

    fn list(&self, name: &str, input: &Value, all: &mut Vec<Setting>) -> Result<(), String> {
        if let Some(fields) = self.old_branch(name, input) {
            for (key, value) in fields {
                self.list(&format!("{name}-{key}"), value, all)?;
            }
            return Ok(());
        }
        let place = self.find(name, input)?;
        let (path, schema) = (place.path, place.schema);
        let setting = |key: Option<&str>, value: &Value| Setting {
            path: path.clone(),
            key: key.map(str::to_owned),
            value: value.clone(),
        };
        if place.key.is_some() || !(schema == "map" || schema.is_object()) {
            all.push(setting(place.key, &place.input));
            return Ok(());
        }
        let fields = place.input.as_object();
        for (key, value) in fields.ok_or_else(|| format!("{path} requires an object"))? {
            if schema == "map" {
                all.push(setting(Some(key), value));
            } else {
                self.list(&format!("{path}-{key}"), value, all)?;
            }
        }
        Ok(())
    }

    /// Whether an argument such as `--storage-auth-secret=VALUE` sets a
    /// credential. Their names can have dashes too.
    pub fn is_secret(&self, arg: &str) -> bool {
        let name = arg.split_once('=').map_or(arg, |(name, _)| name);
        let name = name.trim_start_matches('-');
        let target = self.alias(name).and_then(|alias| alias["target"].as_str());
        let name = target.unwrap_or(name);
        let name = name.split_once('=').map_or(name, |(name, _)| name);
        let ends = name.match_indices('-').map(|(i, _)| &name[i + 1..]);
        ends.chain([name]).any(spt_core::redaction::is_credential)
    }

    /// Resolve aliases against the shipped table only. Never let input supply a
    /// replacement table, which would also make diagnostics attacker-controlled.
    fn alias(&self, name: &str) -> Option<&Value> {
        let aliases = self.values["aliasing"].as_array();
        aliases?.iter().find(|alias| alias["name"] == name)
    }

    /// The fields of an object such as `{"step": {"id": "a"}}` of `test`, which
    /// has no settings of its own and only leads to aliases. The name can be an
    /// alias too: `list` is one, and so is the `accel` in an object of `list`.
    fn old_branch<'a>(&self, name: &str, input: &'a Value) -> Option<&'a Map<String, Value>> {
        let fields = input.as_object()?;
        let leads = |alias: &Value| {
            let rest = alias["name"].as_str().and_then(|n| n.strip_prefix(name));
            rest.is_some_and(|rest| rest.starts_with('-'))
        };
        let aliases = self.values["aliasing"].as_array()?;
        (aliases.iter().any(leads) && self.place(name, Cow::Borrowed(input)).is_err())
            .then_some(fields)
    }

    fn find<'a>(&'a self, name: &'a str, input: &'a Value) -> Result<Place<'a>, String> {
        let (name, input) = if let Some(alias) = self.alias(name) {
            let target = alias["target"].as_str().ok_or_else(|| {
                let reason = alias["reason"].as_str().unwrap_or("no longer supported");
                format!("--{name} is unsupported. {reason}")
            })?;
            match target.split_once('=') {
                Some((key, value)) => (key, Cow::Owned(Value::from(value))),
                None => (target, Cow::Borrowed(input)),
            }
        } else {
            (name, Cow::Borrowed(input))
        };
        self.place(name, input)
    }

    /// Where a name that is no alias leads to.
    fn place<'a>(&'a self, name: &'a str, input: Cow<'a, Value>) -> Result<Place<'a>, String> {
        let mut schema = self.schema();
        let mut path = String::new();
        let mut rest = name;
        // Only descend through schema branches. The entire suffix of a map is
        // one key, including any further dashes.
        loop {
            let (part, tail) = rest
                .split_once('-')
                .map_or((rest, None), |(p, t)| (p, Some(t)));
            schema = schema.get(part).ok_or_else(|| {
                if path.is_empty() {
                    "unknown configuration option".into()
                } else {
                    format!("unknown option under {path}")
                }
            })?;
            if !path.is_empty() {
                path.push('-');
            }
            path.push_str(part);
            if let Some(tail) = tail
                && schema != "map"
            {
                rest = tail;
                continue;
            }
            return Ok(Place {
                path,
                schema,
                key: tail,
                input,
            });
        }
    }

    fn set(
        &self,
        root: &mut Value,
        name: &str,
        input: &Value,
        seed: &mut NamingSeed,
    ) -> Result<(), String> {
        if let Some(fields) = self.old_branch(name, input) {
            for (key, value) in fields {
                self.set(root, &format!("{name}-{key}"), value, seed)?;
            }
            return Ok(());
        }
        let place = self.find(name, input)?;
        let (path, schema, input) = (place.path, place.schema, &*place.input);
        let parts = path.split('-');
        let dst = parts.fold(&mut *root, |dst, part| &mut dst[part]);
        if let Some(key) = place.key {
            return map_entry(dst, &path, key, input, &self.environment);
        }
        if path == "aliasing" {
            return Err("aliasing is read-only".into());
        }
        if schema == "map" {
            for (key, val) in input
                .as_object()
                .ok_or_else(|| format!("{path} requires an object"))?
            {
                map_entry(dst, &path, key, val, &self.environment)?;
            }
        } else if schema.is_object() {
            let fields = input
                .as_object()
                .ok_or_else(|| format!("{path} requires an object"))?;
            for (key, val) in fields {
                self.set(root, &format!("{path}-{key}"), val, seed)?;
            }
        } else {
            *dst = convert(schema, &path, input, &self.environment)?;
            if path == SEED {
                *seed = match input.as_str() {
                    Some(expr) if expr.contains("%{") => NamingSeed::Expression(Arc::from(expr)),
                    _ => NamingSeed::Literal,
                };
            }
        }
        Ok(())
    }
}

fn check(values: &Value) -> Result<(), String> {
    let missing = match values["storage"]["driver"]["type"].as_str() {
        Some("s3" | "dummy-mock" | "mock" | "fs") => None,
        Some("s3-rdma") => (!cfg!(feature = "rdma")).then_some("rdma"),
        Some("s3-aws") => (!cfg!(feature = "s3-aws")).then_some("s3-aws"),
        Some("s3-tables") => (!cfg!(feature = "s3-tables")).then_some("s3-tables"),
        Some("swift" | "atmos") => {
            return Err("retired storage driver, unavailable in native SPT".into());
        }
        _ => return Err("unknown storage-driver-type".into()),
    };
    if let Some(feature) = missing {
        return Err(format!(
            "storage driver unavailable in this build profile, rebuild with --features {feature}"
        ));
    }
    let seed = SEED.split('-').fold(values, |value, part| &value[part]);
    if seed.as_str().is_some_and(expression::dynamic) {
        return Err(format!(
            "unsupported dynamic configuration expression in {SEED}"
        ));
    }
    Ok(())
}

// Shipped lists (quantiles and the alias table in particular) have native
// element types. Only scenario lists pass through the Java text representation.
fn defaults(
    schema: &Value,
    value: &mut Value,
    path: &str,
    env: &Environment,
) -> Result<(), String> {
    if schema.is_object() {
        for (key, child) in value.as_object_mut().ok_or("expected defaults object")? {
            let next = if path.is_empty() {
                key.clone()
            } else {
                format!("{path}-{key}")
            };
            defaults(schema.get(key).ok_or("unknown default")?, child, &next, env)?;
        }
    } else if schema == "map" {
        for (key, child) in value.as_object_mut().ok_or("expected defaults map")? {
            let text = child.as_str().ok_or("expected default text")?;
            *child = resolve(path, now_due(path, key, text), env)?;
        }
    } else if !value.is_null() && schema != "list" && !(schema == "any" && value.is_number()) {
        *value = convert(schema, path, value, env)?;
    }
    Ok(())
}

fn valid_map_key(path: &str, key: &str) -> bool {
    !key.is_empty()
        && !key.chars().any(char::is_control)
        && (path != HEADERS
            || buckets::has_marker(key)
            || key
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b)))
}

fn valid_map_value(path: &str, value: &str) -> bool {
    path != HEADERS || !value.contains(['\r', '\n', '\0'])
}

/// What to evaluate of an entry as soon as it is known. The shipped HTTP Date
/// changes all the time and has a constant first value, which is enough, as the
/// signer has the time of each request.
fn now_due<'a>(path: &str, key: &str, text: &'a str) -> &'a str {
    const FIRST: &str = "%{date:formatNowRfc1123()}";
    let is_date = path == HEADERS && key.eq_ignore_ascii_case("date");
    match text.strip_prefix("#{date:formatNowRfc1123()}") {
        Some(FIRST) if is_date => FIRST,
        _ => text,
    }
}

fn map_entry(
    dst: &mut Value,
    path: &str,
    key: &str,
    input: &Value,
    env: &Environment,
) -> Result<(), String> {
    let invalid = || format!("invalid entry in {path}");
    if !valid_map_key(path, key) {
        return Err(invalid());
    }
    let text = text(input).ok_or_else(invalid)?;
    let text = now_due(path, key, &text);
    let value = resolve(path, text, env)?;
    if !value
        .as_str()
        .is_some_and(|text| valid_map_value(path, text))
    {
        return Err(invalid());
    }
    dst[key] = value;
    Ok(())
}

fn text(value: &Value) -> Option<String> {
    match value {
        Value::Bool(_) | Value::Number(_) => Some(value.to_string()),
        Value::String(s) => Some(s.clone()),
        _ => None,
    }
}

fn convert(schema: &Value, path: &str, input: &Value, env: &Environment) -> Result<Value, String> {
    let kind = schema.as_str().ok_or("unknown schema leaf")?;
    let invalid = || format!("invalid {kind} for {path}");
    if input.is_null() && matches!(kind, "string" | "list" | "any") {
        return Ok(Value::Null);
    }
    if kind == "list"
        && let Some(items) = input.as_array()
    {
        let mut out = vec![];
        for item in items {
            let s = if item.is_null() {
                ":".to_string()
            } else {
                text(item).ok_or_else(invalid)?
            };
            if s.is_empty() || s.contains(',') {
                return Err(invalid());
            }
            out.push(Value::String(s));
        }
        if out.is_empty() {
            out.push(Value::from(""));
        }
        return Ok(Value::Array(out));
    }
    let s = text(input).ok_or_else(invalid)?;
    match kind {
        "int" => s.parse::<i32>().map(Value::from).map_err(|_| invalid()),
        "long" => s.parse::<i64>().map(Value::from).map_err(|_| invalid()),
        "double" => s
            .parse::<f64>()
            .ok()
            .filter(|n| n.is_finite())
            .map(Value::from)
            .ok_or_else(invalid),
        "boolean" if s.eq_ignore_ascii_case("true") => Ok(Value::Bool(true)),
        "boolean" if s.eq_ignore_ascii_case("false") => Ok(Value::Bool(false)),
        "list" if s.is_empty() => Ok(json!([""])),
        "list" => {
            let trimmed = s.trim_end_matches(',');
            if trimmed.is_empty() {
                return Ok(json!([]));
            }
            Ok(Value::Array(trimmed.split(',').map(Value::from).collect()))
        }
        "string" | "any" => resolve(path, &s, env),
        _ => Err(invalid()),
    }
}

fn resolve(path: &str, s: &str, env: &Environment) -> Result<Value, String> {
    // Only some steps need the path, see [Config::settle_output].
    if !EXPRESSIONS.contains(&path) || path == OUTPUT {
        return Ok(Value::from(s));
    }
    evaluate(path, s, env)
}

fn evaluate(path: &str, s: &str, env: &Environment) -> Result<Value, String> {
    let value = match [PREFIX, OUTPUT].contains(&path) && expression::dynamic(s) {
        // All objects of a step share these.
        true => expression::settle(s, env).map(Value::from),
        false => expression::resolve(s, path == SEED, env),
    };
    value.map_err(|e| format!("{e} in {path}"))
}
