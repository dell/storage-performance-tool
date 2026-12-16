use spt_build_info::EngineBuildInfo;
use spt_core::OpType;
use spt_metrics::{StepMetricsRegistry, control_router};
use std::{path::Path, process::Command};

fn version() -> EngineBuildInfo {
    let output = Command::new(env!("CARGO_BIN_EXE_spt-bakeoff"))
        .arg("--version")
        .env_remove("S3_ACCESS_KEY")
        .env_remove("S3_SECRET_KEY")
        .output()
        .unwrap();
    assert!(output.status.success());
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn preserves_the_legacy_probe() {
    let record = version();
    assert_eq!(record.schema_version, 1);
    assert_eq!(record.product, "spt-engine");
    assert!(record.features.iter().any(|name| name == "r1"));
    assert_eq!(
        record,
        EngineBuildInfo::current(record.features.clone()).legacy_record()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
#[ignore = "requires a Git checkout, Go toolchain and CLI dependencies"]
async fn go_collector_accepts_native_version_endpoint() {
    let record = version();
    let expected = record.version.clone();
    let registry = StepMetricsRegistry::new("probe".into(), OpType::Noop, 1, 1, record);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, control_router(registry))
            .await
            .unwrap();
    });
    let status = Command::new("go")
        .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../cli"))
        .env("SPT_TEST_PACKAGED_ENGINE_URL", url)
        .env("SPT_TEST_PACKAGED_ENGINE_VERSION", expected)
        .args([
            "test",
            "-count=1",
            "-timeout=30s",
            "-tags=packaged_engine_canary",
            "-run=^TestPackagedEngineSemanticVersionCanary$",
            "./internal/engineinfo",
        ])
        .status()
        .unwrap();
    server.abort();
    assert!(status.success());
}
