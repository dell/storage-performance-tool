//! `spt_run_params.json`: what a run was asked to do, and what only its own
//! process knew. The names are those of v5.
use crate::{index::lenient, sum};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Without credentials, and without the command itself, as that can have some.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Params {
    pub generated_at: String,
    pub workload_type: String,
    pub label: String,
    pub results_root: String,
    pub scenario_params: Workload,
    #[serde(deserialize_with = "lenient")]
    pub hosts: Vec<Host>,
    /// The steps that were planned.
    #[serde(deserialize_with = "lenient")]
    pub expected_step_ids: Vec<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub host_interfaces: BTreeMap<String, String>,
    /// The details of each delete, as the metrics of its step had them last.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub delete_metrics: BTreeMap<String, Value>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub driver_stats: BTreeMap<String, DriverStats>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub driver_stats_error: String,
    pub cli: Launcher,
    pub engine_info_file: String,
    pub engine_consistency: String,
    pub lifecycle: Lifecycle,
    /// Only v5 has an engine in a container with an interface of its own.
    #[serde(skip_serializing)]
    pub spt_image: String,
    #[serde(skip_serializing)]
    pub base_url: String,
    /// A copy of the script of the run.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub scenario_stored_path: String,
    #[serde(skip_serializing)]
    pub results_options: Options,
}

/// The parameters of a workload.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct Workload {
    #[serde(rename = "RunID")]
    pub run_id: i64,
    #[serde(deserialize_with = "lenient")]
    pub endpoints: Vec<String>,
    pub bucket: String,
    pub bucket_count: usize,
    #[serde(deserialize_with = "lenient")]
    pub bucket_names: Vec<String>,
    pub prefix: String,
    pub threads: u64,
    #[serde(rename = "S3Driver")]
    pub s3_driver: String,
    pub object_size: String,
    pub object_count: u64,
    /// The shares of a mixed workload in percent.
    pub get_distrib: u32,
    pub put_distrib: u32,
    pub delete_distrib: u32,
    pub stat_distrib: u32,
    pub duration: String,
    pub cleanup: bool,
    pub slice_endpoints: bool,
    #[serde(deserialize_with = "lenient")]
    pub interfaces: Vec<String>,
    pub range_size: String,
    /// Each read has chosen any of the objects.
    pub read_random_objects: bool,
    #[serde(skip_serializing)]
    pub keep_scenario: bool,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Host {
    pub host: String,
    /// As the user gave it.
    pub original: String,
}

/// The program that started the run.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Launcher {
    pub version: String,
    pub revision: String,
    pub build_time: String,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Lifecycle {
    pub workload: Phase,
}

/// How the run ended.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Phase {
    pub state: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub error: String,
    /// What the engine of v5 said.
    #[serde(rename = "failureMessage", skip_serializing)]
    pub(crate) message: String,
}

impl Phase {
    pub fn new(state: &str, error: String) -> Self {
        Self {
            state: state.into(),
            error,
            ..Self::default()
        }
    }

    /// Why it has no results of a whole run, for its reader.
    pub(crate) fn trouble(&self) -> Option<String> {
        match &*self.state {
            "STOPPED" => Some("The run was stopped before its end".into()),
            "FAILED" => Some(self.because("The run failed")),
            // v5 has refused it before its first step.
            "rejected" => Some(self.because("The run was rejected")),
            _ => None,
        }
    }

    fn because(&self, what: &str) -> String {
        let mut reasons = [&self.error, &self.message].into_iter();
        match reasons.find(|reason| !reason.is_empty()) {
            Some(reason) => format!("{what}: {reason}"),
            None => what.into(),
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Options {
    pub(crate) auto_results: bool,
    pub(crate) debug: bool,
    pub(crate) shutdown_on_complete: bool,
    pub(crate) shutdown_linger_seconds: u64,
}

/// What a storage driver counts beside the operations, in names of its own.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct DriverStats {
    pub driver: String,
    pub counters: BTreeMap<String, u64>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub gauges: BTreeMap<String, u64>,
    /// The number of workers in a sum.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reporting: Option<u64>,
    /// Some worker is missing in it.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub partial: bool,
}

const RDMA: &str = "s3-rdma";

/// Requests with their payload over HTTP, by choice or because RDMA was not
/// possible.
const OVER_HTTP: [&str; 6] = [
    "http_rdma_unavailable",
    "http_below_threshold",
    "http_ineligible",
    "http_oversize",
    "http_fallback",
    "rdma_declined_served_over_http",
];

/// An RDMA request that was sent ends in one of them.
const OUTCOMES: [&str; 6] = [
    "rdma_transferred",
    "rdma_declined_served_over_http",
    "rdma_declined_failed",
    "rdma_request_failed",
    "rdma_protocol_error",
    "rdma_timed_out",
];

const PROBLEMS: [(&str, &str); 10] = [
    (
        "rdma_declined_failed",
        "RDMA requests declined by the server and failed",
    ),
    ("rdma_request_failed", "RDMA requests ended in failure"),
    (
        "rdma_protocol_error",
        "RDMA replies broke the reply contract",
    ),
    ("rdma_timed_out", "RDMA requests timed out"),
    ("prepare_failed", "attempts failed in RDMA preparation"),
    (
        "registration_failed_pooled",
        "pooled buffer registrations failed",
    ),
    (
        "registration_failed_on_demand",
        "per-operation buffer registrations failed",
    ),
    (
        "allocation_failed_pooled",
        "pooled buffer allocations failed",
    ),
    (
        "allocation_failed_on_demand",
        "per-operation buffer allocations failed",
    ),
    ("token_generation_failed", "RDMA token generations failed"),
];

/// How the payloads of a step moved. Each number counts requests, so that it
/// has each repetition and each part of an upload.
#[derive(Debug, PartialEq)]
pub(crate) struct DataPath {
    pub over_rdma: u64,
    pub over_http: u64,
    pub problems: Vec<String>,
}

impl DriverStats {
    /// Count what another driver of the same kind has done too.
    pub fn add(&mut self, other: &Self) {
        self.driver.clone_from(&other.driver);
        for (all, more) in [
            (&mut self.counters, &other.counters),
            (&mut self.gauges, &other.gauges),
        ] {
            for (name, count) in more {
                let all = all.entry(name.clone()).or_default();
                *all = all.saturating_add(*count);
            }
        }
        self.partial |= other.partial;
    }

    /// None for another driver, and for a step without payloads and problems.
    pub(crate) fn data_path(&self) -> Option<DataPath> {
        let count = |name: &str| self.counters.get(name).copied().unwrap_or(0);
        let sum = |names: &[&str]| sum(names.iter().map(|name| count(name)));
        let problems = PROBLEMS.iter().map(|(name, text)| (count(name), *text));
        // An answer can be counted before its request.
        let open = count("rdma_requests_sent").saturating_sub(sum(&OUTCOMES));
        let open = (open, "RDMA requests had no outcome when the step ended");
        let problems = problems.chain([open]).filter(|(count, _)| *count > 0);
        let path = DataPath {
            over_rdma: count("rdma_transferred"),
            over_http: sum(&OVER_HTTP),
            problems: problems
                .map(|(count, text)| format!("{count} {text}"))
                .collect(),
        };
        let busy = path.over_rdma > 0 || path.over_http > 0 || !path.problems.is_empty();
        (self.driver == RDMA && busy).then_some(path)
    }
}

#[test]
fn a_data_path_has_what_went_wrong() {
    let counters = [
        ("rdma_requests_sent", 10),
        ("rdma_transferred", 5),
        ("rdma_declined_served_over_http", 2),
        ("rdma_timed_out", 1),
        ("http_below_threshold", 4),
    ];
    let counters = counters
        .map(|(name, count)| (name.to_owned(), count))
        .into();
    let mut stats = DriverStats {
        driver: RDMA.into(),
        counters,
        ..DriverStats::default()
    };
    let problems = [
        "1 RDMA requests timed out",
        "2 RDMA requests had no outcome when the step ended",
    ];
    let problems = problems.map(str::to_owned).into();
    assert_eq!(
        stats.data_path(),
        Some(DataPath {
            over_rdma: 5,
            over_http: 6,
            problems
        })
    );
    stats.driver = "s3".into();
    assert_eq!(stats.data_path(), None);
    stats = DriverStats {
        driver: RDMA.into(),
        ..DriverStats::default()
    };
    assert_eq!(stats.data_path(), None);
}
