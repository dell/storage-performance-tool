//! Single-use control sessions. Run on a control runtime, never on an I/O shard.
mod client;
mod clock;
mod rpc;
mod server;
mod steps;
pub(crate) use steps::engine_drain;
pub use steps::{Finished, LoadInput, Prepared, Progress, StepInput, Steps};
pub(crate) use wire::StepReply;
pub use wire::{Artifact, InspectNics, Phase};
#[cfg(test)]
mod tests;
mod wire;

use std::time::Duration;

use aws_lc_rs::rand::{SecureRandom, SystemRandom};
use spt_build_info::{Consistency, EngineBuildInfo, RecordStatus, assess_native};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::time::timeout;
use tonic::metadata::{Ascii, MetadataValue};

pub use client::{Controller, corrupt};
pub use clock::clock;
pub use server::{Stop, Worker};

/// Idle shutdown and preparation use this deadline. Engine steps can
/// extend it to cover validated operation waits.
pub const BASE_DRAIN: Duration = Duration::from_secs(30);
pub const IDLE_EXIT_TIMEOUT: Duration = Duration::from_secs(BASE_DRAIN.as_secs() + 5);

/// How long a worker waits for the next command before it gives up.
pub const LEASE: Duration = Duration::from_secs(15);

const PROTOCOL: u32 = 17;
/// An explicit negative reply from a worker with an inspector. It is
/// informational only for a listing, never sufficient for plan admission.
pub const NIC_REPORT_UNAVAILABLE: &[u8] = b"null";
const NIC_REPORT_LIMIT: usize = 1024 * 1024;
const MESSAGE_LIMIT: usize = 16 * 1024;
pub const DETAILS_LIMIT: usize = 8 * 1024;
/// The longest report of a [Prepared::setup].
pub const SETUP_LIMIT: usize = 1024 * 1024;
const REPLY_LIMIT: usize = MESSAGE_LIMIT + spt_core::WORKER_STATISTICS_LIMIT as usize;
pub(crate) const RPC_TIMEOUT: Duration = Duration::from_secs(5);
/// Leave one second for framing and the return trip.
pub const INSPECTION_TIMEOUT: Duration = RPC_TIMEOUT.saturating_sub(Duration::from_secs(1));
const AUTH: &str = "authorization";

/// Only the authenticated launch channel can supply a trusted certificate.
/// For SSH forwarding, use the worker port to open the supplied stream.
pub struct Contact {
    pub port: u16,
    pub certificate_der: Vec<u8>,
}

/// Deliberately opaque, non-cloneable and without Debug or serialization.
pub struct LaunchKey(MetadataValue<Ascii>);

impl LaunchKey {
    fn from_bytes(bytes: &[u8; 32]) -> Self {
        let mut value = MetadataValue::try_from(format!("Bearer {}", hex::encode(bytes)))
            .expect("hex is valid ASCII");
        value.set_sensitive(true);
        Self(value)
    }

    /// Keep the private pipe open after sending. EOF stops the worker.
    pub async fn send(pipe: &mut (impl AsyncWrite + Unpin)) -> Result<Self, &'static str> {
        let mut bytes = [0; 32];
        SystemRandom::new()
            .fill(&mut bytes)
            .map_err(|_| "worker key generation failed")?;
        timeout(RPC_TIMEOUT, async {
            pipe.write_all(&bytes).await?;
            pipe.flush().await
        })
        .await
        .map_err(|_| "worker key write timed out")?
        .map_err(|_| "worker key write failed")?;
        Ok(Self::from_bytes(&bytes))
    }
}

fn valid_lease(lease: Duration) -> bool {
    (Duration::from_millis(100)..=Duration::from_secs(300)).contains(&lease)
        && lease.subsec_nanos().is_multiple_of(1_000_000)
}

fn encode(build: &EngineBuildInfo) -> Result<Vec<u8>, &'static str> {
    if build.schema_version != 2 || build.status() != RecordStatus::Complete {
        return Err("complete native build identity required");
    }
    let bytes = serde_json::to_vec(build).map_err(|_| "invalid build identity")?;
    if bytes.len() > MESSAGE_LIMIT / 2 {
        return Err("build identity too large");
    }
    Ok(bytes)
}

fn check_peer(
    build: &EngineBuildInfo,
    protocol: u32,
    bytes: &[u8],
) -> Result<EngineBuildInfo, &'static str> {
    if protocol != PROTOCOL {
        return Err("unsupported worker protocol");
    }
    let peer: EngineBuildInfo =
        serde_json::from_slice(bytes).map_err(|_| "invalid peer build identity")?;
    if peer.status() != RecordStatus::Complete
        || assess_native(&[build.clone(), peer.clone()]) != Consistency::Consistent
    {
        return Err("incompatible peer build identity");
    }
    Ok(peer)
}
