use crate::{Environment, Flags, Run, rdma};
use http::Uri;

const BUCKET: &str = "missing or invalid --bucket or S3_BUCKET";

/// What the generated steps have to know about the storage.
pub struct Target {
    /// Absent if the user's list names the buckets.
    pub bucket: Option<String>,
    pub driver: &'static str,
}

impl Flags {
    pub fn s3(&self, env: &Environment, run: &mut Run, named: bool) -> Result<Target, String> {
        let rdma = rdma::selected(self.s3_driver.as_deref(), &self.rdma, env)?;
        let bucket = self.bucket_name(env, &mut run.warnings)?;
        if bucket.is_none() && !named {
            return Err(BUCKET.into());
        }
        let endpoints: Vec<_> = if self.endpoints.is_empty() {
            env.get("S3_ENDPOINTS")
                .or(env.get("S3_ENDPOINT"))
                .ok_or("missing --endpoints or S3_ENDPOINTS")?
                .split(',')
                .collect()
        } else {
            self.endpoints.iter().map(String::as_str).collect()
        };
        let mut interfaces = self
            .interfaces
            .as_deref()
            .or(env.get("SPT_INTERFACES"))
            .filter(|list| !list.trim().is_empty())
            .map(crate::verify::interface_entries)
            .transpose()?;
        if run.fleet.is_none()
            && let Some(local) = run.host_interfaces.get("127.0.0.1")
        {
            interfaces = (!local.is_empty()).then(|| local.clone());
        }
        if let Some(entries) = &interfaces {
            run.engine_args
                .push(format!("--storage-net-interfaces={}", entries.join(",")));
        }
        if self.slice_endpoints && run.fleet.is_some() {
            run.engine_args
                .push("--storage-net-node-slice=true".to_owned());
        }
        if interfaces.is_some() || run.host_interfaces.values().any(|list| !list.is_empty()) {
            self.rdma.reject_single_nic(env)?;
        }
        run.rdma = rdma;
        if rdma {
            run.engine_args
                .extend(self.rdma.settings(env, &mut run.warnings)?);
        }
        let bound = rdma
            || interfaces.is_some()
            || run.host_interfaces.values().any(|list| !list.is_empty());
        let selection = self.selection.settings()?;
        if !selection.is_empty() && (bound || self.slice_endpoints) {
            return Err(
                "--endpoint-selection cannot be combined with --slice-endpoints, a NIC Set or RDMA"
                    .into(),
            );
        }
        let (tls, nodes) = parse_nodes(&endpoints)?;
        let given = endpoints.iter().filter(|e| !e.trim().is_empty());
        // Otherwise a repeated endpoint is the same one.
        if !selection.is_empty() && nodes.len() < given.count() {
            return Err(
                "--endpoint-selection requires that no entry of --endpoints is there twice".into(),
            );
        }
        run.engine_args.extend(selection);
        let port = nodes[0].1;
        let common = !bound && nodes.iter().all(|node| node.1 == port);
        let addresses = nodes.into_iter().map(|(name, port)| {
            if common {
                name
            } else {
                format!("{name}:{port}")
            }
        });
        let addresses = addresses.collect::<Vec<_>>().join(",");
        run.engine_args
            .push(format!("--storage-net-node-addrs={addresses}"));
        if common {
            run.engine_args
                .push(format!("--storage-net-node-port={port}"));
        }
        run.engine_args
            .push(format!("--storage-net-ssl-enabled={tls}"));
        let uid = self
            .access_key
            .as_deref()
            .or(env.get("S3_ACCESS_KEY"))
            .filter(|v| !v.is_empty())
            .ok_or("missing --access-key or S3_ACCESS_KEY")?;
        let secret = self
            .secret_key
            .as_deref()
            .or(env.get("S3_SECRET_KEY"))
            .filter(|v| !v.is_empty())
            .ok_or("missing --secret-key or S3_SECRET_KEY")?;
        let version = self
            .auth_version
            .or(env.parse("S3_AUTH_VERSION", self.auth_version.is_none())?)
            .unwrap_or(4);
        if !matches!(version, 2 | 4) {
            return Err("--auth-version must be 2 or 4".into());
        }
        run.engine_args.extend([
            format!("--storage-auth-uid={uid}"),
            format!("--storage-auth-secret={secret}"),
            format!("--storage-auth-version={version}"),
            format!(
                "--storage-targetBucket-provision={}",
                self.provision_target_bucket
            ),
        ]);
        if let Some(region) = self.region.as_deref().or(env.get("S3_REGION")) {
            run.engine_args.push(format!("--storage-region={region}"));
        }
        Ok(Target {
            bucket,
            driver: if rdma { "s3-rdma" } else { "s3" },
        })
    }

    fn bucket_name(
        &self,
        env: &Environment,
        warnings: &mut Vec<String>,
    ) -> Result<Option<String>, String> {
        let mut buckets = self.buckets.iter().map(String::as_str).collect::<Vec<_>>();
        if buckets.is_empty()
            && self.bucket.is_none()
            && self.bucket_count.is_none()
            && let Some(csv) = env.get("S3_BUCKETS")
        {
            if env.get("S3_BUCKET").is_some() {
                warnings.push("using S3_BUCKETS, ignoring S3_BUCKET".into());
            }
            buckets.extend(csv.split(','));
        }
        if buckets.len() > 1 || self.bucket_count.is_some_and(|n| n != 1) {
            return Err("this build supports one target bucket. Set --bucket explicitly to override S3_BUCKETS".into());
        }
        let given = buckets
            .first()
            .copied()
            .or(self.bucket.as_deref())
            .or(env.get("S3_BUCKET"))
            .unwrap_or_default()
            .trim();
        if given.is_empty() {
            return Ok(None);
        }
        // A delete may take the lack of a bucket as leave to use all of them,
        // so a slash alone is an error.
        let bucket = given.trim_start_matches('/');
        if matches!(bucket, "" | "." | "..")
            || !bucket
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))
        {
            return Err(BUCKET.into());
        }
        Ok(Some(bucket.into()))
    }
}

/// Whether they use TLS, and each distinct endpoint. There is at least one.
pub(super) fn parse_nodes(raw: &[&str]) -> Result<(bool, Vec<(String, u16)>), String> {
    const INVALID: &str =
        "invalid --endpoints. Use HTTP(S) URLs with a host and optional port only";
    let mut nodes = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut secure = None;
    for endpoint in raw {
        let endpoint = endpoint.trim();
        if endpoint.is_empty() {
            continue;
        }
        let uri = endpoint.parse::<Uri>().map_err(|_| INVALID)?;
        let tls = match uri.scheme_str() {
            Some("https") => true,
            Some("http") => false,
            _ => return Err(INVALID.into()),
        };
        if secure.replace(tls).is_some_and(|old| old != tls) {
            return Err("all endpoints must use the same scheme".into());
        }
        let addr = uri.authority().ok_or(INVALID)?;
        let host = addr.host();
        if host.is_empty() || endpoint.contains(['@', '#', '?']) || uri.path() != "/" {
            return Err(INVALID.into());
        }
        let port = if host == addr.as_str() {
            if tls { 443 } else { 80 }
        } else {
            addr.port_u16().filter(|p| *p > 0).ok_or(INVALID)?
        };
        let node = (host.to_owned(), port);
        if seen.insert(node.clone()) {
            nodes.push(node);
        }
    }
    Ok((secure.ok_or(INVALID)?, nodes))
}
