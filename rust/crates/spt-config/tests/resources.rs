//! Rebuild the archive snapshot from the Java engine, with no Cargo feature filtering.
use serde_json::{Value, json};
use std::{
    fs,
    path::{Path, PathBuf},
};

fn discover(dir: &Path, schemas: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_str().unwrap();
        if entry.file_type().unwrap().is_dir() {
            if !name.starts_with('.') && !matches!(name, "build" | "test" | "java" | "scala") {
                discover(&path, schemas);
            }
        } else if name.starts_with("config-schema")
            && name.ends_with(".yaml")
            && dir.ends_with("src/main/resources")
        {
            schemas.push(path);
        }
    }
}

fn merge(dst: &mut Value, src: Value, schema: bool) {
    if let Value::Object(fields) = src {
        assert!(dst.is_null() || dst.is_object());
        if dst.is_null() {
            *dst = json!({});
        }
        for (key, val) in fields {
            merge(&mut dst[key], val, schema);
        }
    } else {
        assert!(
            !schema || dst.is_null() || *dst == src,
            "conflicting schema types"
        );
        *dst = src;
    }
}

fn snapshot() -> String {
    let mut paths = Vec::new();
    for dir in ["../../../engine/core", "../../../engine/extensions"] {
        discover(Path::new(dir), &mut paths);
    }
    // ConfigUtil.merge takes the last leaf. Use lexical resource path order
    // (s3 after s3-rdma and s3-tables), then the base as in Main.collectDefaults.
    paths.sort_by_key(|p| p.to_string_lossy().replace('\\', "/"));
    assert_eq!(paths.len(), 12);
    assert!(paths[0].ends_with("config-schema.yaml"));
    paths.rotate_left(1);
    let mut schema = json!({});
    let mut defaults = json!({});
    for path in paths {
        let name = path
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .replace("config-schema", "defaults");
        let values = path.parent().unwrap().join("config").join(name);
        for (path, target, is_schema) in [(path, &mut schema, true), (values, &mut defaults, false)]
        {
            let content = fs::read_to_string(path).unwrap();
            merge(
                target,
                serde_yaml_ng::from_str(&content).unwrap(),
                is_schema,
            );
        }
    }
    format!(
        "{}\n",
        serde_json::to_string_pretty(&json!([schema, defaults])).unwrap()
    )
}

#[test]
fn engine_yaml_matches_snapshot() {
    assert_eq!(snapshot(), include_str!("../config.json"));
}

#[test]
#[ignore = "regenerates the tracked configuration snapshot"]
fn refresh_snapshot() {
    fs::write("config.json", snapshot()).unwrap();
}
