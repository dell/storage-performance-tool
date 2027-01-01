//! The requests of a step about its objects, sent by the official AWS SDK for
//! Rust. The requests beside them go through the native client.
mod lane;
mod settings;
mod watch;

use aws_sdk_s3::{
    Client,
    config::{
        BehaviorVersion, Credentials, Region, StalledStreamProtectionConfig, retry::RetryConfig,
        timeout::TimeoutConfig,
    },
};
use lane::Lane;
use serde_json::Value;
use settings::Settings;
pub use settings::stop_timeout;
use spt_driver_s3::{
    Checksum, ClientConfig, Note,
    sdk::{Sdk, Sender},
};
use std::{
    cell::RefCell,
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
    },
};
use watch::Counts;

/// The client of a step with these settings, which are those of the whole
/// engine.
pub fn client(config: &Value) -> Result<ClientConfig, String> {
    let settings = Settings::parse(config)?;
    let native = ClientConfig::from_config(&settings::native(config))?;
    let shared = Shared {
        sites: native.sites(),
        settings,
        counts: Arc::default(),
        late: AtomicU64::new(0),
        corrupt: AtomicU64::new(0),
        open: Mutex::default(),
        unknown: AtomicU64::new(0),
        lost: AtomicU64::new(0),
        reason: OnceLock::new(),
        next: AtomicUsize::new(0),
    };
    Ok(native.with_sdk(Arc::new(Aws(Arc::new(shared)))))
}

struct Aws(Arc<Shared>);

/// What all lanes of a step share.
struct Shared {
    settings: Settings,
    /// The URL and the region of each endpoint.
    sites: Vec<(String, String)>,
    counts: Arc<Counts>,
    /// Requests that took too long in all.
    late: AtomicU64,
    /// Answers whose content has another checksum than they say.
    corrupt: AtomicU64,
    /// The endpoint, and the bucket, key and ID, of uploads that the driver has
    /// started for single objects, and that it has to abort at the end of the
    /// step.
    open: Mutex<Vec<(usize, [String; 3])>>,
    /// Uploads that requests without an answer may have started.
    unknown: AtomicU64,
    /// Requests without an answer, and why the first one has none.
    lost: AtomicU64,
    reason: OnceLock<String>,
    /// The endpoint of the next lane.
    next: AtomicUsize,
}

impl Shared {
    fn clients(&self) -> Vec<Client> {
        let settings = &self.settings;
        let secure = self.sites.iter().any(|(url, _)| url.starts_with("https:"));
        let http = watch::client(secure, settings.limits.clone(), self.counts.clone());
        let clients = self.sites.iter().map(|(url, region)| {
            let timeouts = TimeoutConfig::builder().connect_timeout(settings.limits.connect);
            let user = Credentials::new(&settings.uid, &settings.secret, None, None, "spt");
            let config = aws_sdk_s3::Config::builder()
                .behavior_version(BehaviorVersion::latest())
                .endpoint_url(url)
                .region(Region::new(region.clone()))
                .credentials_provider(user)
                .force_path_style(true)
                .disable_s3_express_session_auth(true)
                // The HTTP client has its own, which says what it has done.
                .stalled_stream_protection(StalledStreamProtectionConfig::disabled())
                .timeout_config(timeouts.build())
                .retry_config(RetryConfig::standard())
                .http_client(http.clone());
            Client::from_conf(config.build())
        });
        clients.collect()
    }
}

thread_local! {
    /// Each thread has the connections of its lanes, and nobody else's.
    static CLIENTS: RefCell<Vec<(Weak<Shared>, Vec<Client>)>> = const { RefCell::new(Vec::new()) };
}

impl Sdk for Aws {
    fn sender(&self) -> Box<dyn Sender> {
        let site = self.0.next.fetch_add(1, Relaxed) % self.0.sites.len();
        let client = CLIENTS.with_borrow_mut(|all| {
            all.retain(|(step, _)| step.strong_count() > 0);
            let this = Arc::downgrade(&self.0);
            let known = all.iter().position(|(step, _)| step.ptr_eq(&this));
            let known = known.unwrap_or_else(|| {
                all.push((this, self.0.clients()));
                all.len() - 1
            });
            all[known].1[site].clone()
        });
        Box::new(Lane::new(self.0.clone(), client, site))
    }

    fn introduction(&self) -> Vec<Note> {
        self.0.settings.notes.clone()
    }

    fn summary(&self) -> Vec<Note> {
        let shared = &self.0;
        // Its requests count, too.
        let open = lane::clean_up(shared) as u64 + shared.unknown.load(Relaxed);
        let limits = &shared.settings.limits;
        let mut notes = Vec::new();
        let count = |count: &AtomicU64| Some(count.load(Relaxed)).filter(|n| *n > 0);
        if let Some(n) = count(&shared.counts.repeated) {
            let text = format!(
                "the AWS SDK has sent {n} request(s) again, which the results count as part of the first one"
            );
            notes.push(("INFO", text));
        }
        if let Some((n, most)) = count(&shared.counts.stalled).zip(limits.stall) {
            let most = most.as_millis();
            let text = format!(
                "{n} attempt(s) ended as their connection moved no data for storage.crt.socketTimeoutMs={most}"
            );
            notes.push(("WARN", text));
        }
        if let Some((n, most)) = count(&shared.late).zip(shared.settings.request) {
            let most = most.as_millis();
            let text = format!("{n} request(s) ended after storage.crt.requestTimeoutMs={most}");
            notes.push(("WARN", text));
        }
        if let Some(n) = count(&shared.corrupt) {
            let text = format!("{n} answer(s) had content with another checksum than they said");
            notes.push(("WARN", text));
        }
        if let Some((n, reason)) = count(&shared.lost).zip(shared.reason.get()) {
            let text = format!("{n} request(s) had no complete answer, the first one: {reason}");
            notes.push(("WARN", text));
        }
        if open > 0 {
            let text = format!(
                "{open} multipart upload(s) may still be open at the target, as the request that started or aborted each of them had no answer, or the abort failed"
            );
            notes.push(("WARN", text));
        }
        notes
    }

    fn checksum(&self) -> Checksum {
        self.0.settings.checksum.unwrap_or(Checksum::Crc32)
    }
}
