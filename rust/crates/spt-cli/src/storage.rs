use crate::{
    Environment, Flags, Run, Workload,
    buckets::{Chosen, INVALID, Several},
    rdma::Driver,
};
use http::Uri;

/// What the generated steps have to know about the storage.
pub struct Target {
    /// Absent if the user's list names the buckets.
    pub bucket: Option<String>,
    pub several: Option<Several>,
    pub driver: &'static str,
}

impl Flags {
    pub fn s3(
        &self,
        env: &Environment,
        run: &mut Run,
        workload: Workload,
    ) -> Result<Target, String> {
        let Chosen { bucket, several } = self.choose_buckets(env, workload, &mut run.warnings)?;
        let named = workload == Workload::Delete && self.items_file.is_some();
        if bucket.is_none() && !named {
            return Err(INVALID.into());
        }
        if let Some(several) = &several {
            run.notes.push(several.note());
        }
        let driver = self.connect(env, run)?;
        Ok(Target {
            bucket,
            several,
            driver: driver.name(),
        })
    }

    /// Choose the driver, and say how it gets to which endpoints.
    pub fn connect(&self, env: &Environment, run: &mut Run) -> Result<Driver, String> {
        let driver = Driver::selected(self.s3_driver.as_deref(), &self.rdma, env)?;
        let rdma = driver == Driver::Rdma;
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
        let several_paths =
            interfaces.is_some() || run.host_interfaces.values().any(|list| !list.is_empty());
        if several_paths && driver == Driver::Aws {
            return Err(
                "--interfaces needs the default S3 driver or --s3-driver rdma, not --s3-driver aws"
                    .into(),
            );
        }
        if several_paths {
            self.rdma.reject_single_nic(env)?;
        }
        run.rdma = rdma;
        if rdma {
            run.engine_args
                .extend(self.rdma.settings(env, &mut run.warnings)?);
        }
        let bound = rdma || several_paths;
        let selection = self.selection.settings()?;
        if !selection.is_empty() && driver == Driver::Aws {
            return Err(
                "--endpoint-selection needs the default S3 driver, not --s3-driver aws".into(),
            );
        }
        if !selection.is_empty() && (bound || self.slice_endpoints) {
            return Err(
                "--endpoint-selection cannot be combined with --slice-endpoints, a NIC Set or RDMA"
                    .into(),
            );
        }
        self.reach(env, run, bound)?;
        run.engine_args.extend(selection);
        run.engine_args.push(format!(
            "--storage-targetBucket-provision={}",
            self.provision_target_bucket
        ));
        Ok(driver)
    }

    /// The endpoints as the user wrote them.
    pub fn given_endpoints<'a>(&'a self, env: &'a Environment) -> Result<Vec<&'a str>, String> {
        let all: Vec<_> = if self.endpoints.is_empty() {
            env.get("S3_ENDPOINTS")
                .or(env.get("S3_ENDPOINT"))
                .ok_or("missing --endpoints or S3_ENDPOINTS")?
                .split(',')
                .collect()
        } else {
            self.endpoints.iter().map(String::as_str).collect()
        };
        let all = all.into_iter().map(str::trim);
        Ok(all.filter(|one| !one.is_empty()).collect())
    }

    /// Say where the storage is, and who asks. Requests over `bound` routes
    /// need the port of each endpoint.
    pub fn reach(&self, env: &Environment, run: &mut Run, bound: bool) -> Result<(), String> {
        let endpoints = self.given_endpoints(env)?;
        let (tls, nodes) = parse_nodes(&endpoints)?;
        // Otherwise a repeated endpoint is the same one.
        if nodes.len() < endpoints.len() && !self.selection.settings()?.is_empty() {
            return Err(
                "--endpoint-selection requires that no entry of --endpoints is there twice".into(),
            );
        }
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
        ]);
        if let Some(region) = self.region.as_deref().or(env.get("S3_REGION")) {
            run.engine_args.push(format!("--storage-region={region}"));
        }
        Ok(())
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
