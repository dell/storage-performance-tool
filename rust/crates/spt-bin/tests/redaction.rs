use serde_json::Value;
use std::{fs, path::Path, process::Command};

fn engine(home: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_spt"));
    command
        .current_dir(home)
        .env_clear()
        .env("HOME", home)
        .env("SPT_LOG_DIR", home)
        .args([
            "engine",
            "--load-step-id=sample",
            "--load-op-limit-count=1",
            "--storage-net-http-headers-PaSsWoRd=marker-password",
            "--storage-net-http-headers-Authorization=marker-auth",
            "--storage-net-http-uri-args-ToKeN=marker-token",
            "--storage-net-http-uri-args-password=marker-query",
            "--storage-net-http-uri-args-Signature=marker-auth-private",
            "--storage-net-http-uri-args-format=useful",
        ]);
    #[cfg(windows)]
    if let Some(root) = std::env::var_os("SystemRoot") {
        command.env("SystemRoot", root);
    }
    command
}

fn assert_masked(bytes: &[u8]) {
    let text = String::from_utf8_lossy(bytes);
    // The shorter Authorization value is also a prefix of Signature.
    assert!(!text.contains("marker-") && !text.contains("-private"));
}

#[test]
fn successful_step_masks_config_and_preserves_metadata() {
    let home = tempfile::tempdir().unwrap();
    let result = engine(home.path()).output().unwrap();
    assert_masked(&result.stdout);
    assert_masked(&result.stderr);
    assert!(result.status.success());
    let dir = home.path().join("log/sample");
    for entry in fs::read_dir(&dir).unwrap() {
        assert_masked(&fs::read(entry.unwrap().path()).unwrap());
    }
    let config: Value =
        serde_yaml_ng::from_slice(&fs::read(dir.join("config.yaml")).unwrap()).unwrap();
    let http = &config["storage"]["net"]["http"];
    assert_eq!(http["headers"]["PaSsWoRd"], "***");
    assert_eq!(http["uri"]["args"]["ToKeN"], "***");
    assert_eq!(http["uri"]["args"]["format"], "useful");
}

#[test]
fn rejected_s3_settings_never_expose_their_values() {
    let home = tempfile::tempdir().unwrap();
    let result = engine(home.path())
        .args([
            "--storage-driver-type=s3",
            "--storage-auth-uid=marker-id",
            "--storage-auth-secret=marker-secret",
        ])
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert_masked(&result.stdout);
    assert_masked(&result.stderr);
    let reason = "storage.net.http.headers.Authorization is set by SPT itself";
    assert!(String::from_utf8_lossy(&result.stderr).contains(reason));
    assert!(!home.path().join("log/sample").exists());
}

#[cfg(unix)]
#[test]
fn trusted_script_print_error_and_redirects_are_scrubbed() {
    let home = tempfile::tempdir().unwrap();
    fs::write(
        home.path().join("run.js"),
        r#"
        const auth = config.stringVal('storage-net-http-headers-Authorization');
        const signature = config.stringVal('storage-net-http-uri-args-Signature');
        if (signature !== auth + '-private') throw Error('trusted lookup failed');
        print('example', auth, signature, S3_SESSION_TOKEN);
        spt.exec(['echo', signature], {stdout:{to:'test.txt'}});
        spt.exec(['echo', auth, S3_SESSION_TOKEN], {stdout:{appendTo:'test.txt'}});
        spt.exec(['echo', 'inherited', signature], {stdout:'inherit'});
        throw Error('reason ' + signature);
    "#,
    )
    .unwrap();
    let result = engine(home.path())
        .arg("--run-scenario=run.js")
        .env("S3_SESSION_TOKEN", "marker-env")
        .output()
        .unwrap();
    assert_eq!(result.status.code(), Some(1));
    assert_masked(&result.stdout);
    assert_masked(&result.stderr);
    let err = String::from_utf8_lossy(&result.stderr);
    assert!(err.contains("example *** *** ***"));
    assert!(err.contains("inherited ***"));
    assert!(err.contains("reason ***"));
    let redirected = fs::read_to_string(home.path().join("test.txt")).unwrap();
    assert_eq!(redirected, "***\n*** ***\n");
}

#[test]
fn thrown_values_are_scrubbed_before_the_diagnostic_length_limit() {
    let home = tempfile::tempdir().unwrap();
    fs::write(
        home.path().join("long.js"),
        "throw 'a'.repeat(2010) + config.stringVal('storage-net-http-uri-args-Signature');",
    )
    .unwrap();
    let output = engine(home.path())
        .arg("--run-scenario=long.js")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert_masked(&output.stderr);
    assert!(String::from_utf8_lossy(&output.stderr).contains("aaa***"));
}
