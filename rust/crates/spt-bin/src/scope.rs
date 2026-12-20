//! Explicit placement for the standalone native engine or node, before
//! starting the control runtime. Never change the caller's cgroup.
pub const REENTRY: &str = "--spt-check-scope";

pub struct Slice(String);

impl Slice {
    pub fn parse(name: &str) -> Result<Self, &'static str> {
        let slice = Self(name.to_owned());
        let stem = slice.0.strip_suffix(".slice").unwrap_or_default();
        if slice.0.len() > 255
            || stem.split('-').any(|part| {
                part.is_empty()
                    || !part.as_bytes()[0].is_ascii_alphanumeric()
                    || !part
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"_.".contains(&c))
            })
        {
            return Err(
                "invalid --cgroup-slice, expected a system slice name such as engines.slice",
            );
        }
        Ok(slice)
    }

    #[cfg(any(target_os = "linux", test))]
    fn contains_scope(&self, membership: &str) -> bool {
        // A system slice a-b.slice is nested under a.slice. Checking just
        // the last component could mistake a user-manager scope for one
        // charged to the requested system slice.
        let Some(path) = membership
            .lines()
            .find_map(|line| line.strip_prefix("0::/"))
        else {
            return false;
        };
        // systemd escapes reserved cgroup names independently at each
        // level, e.g. _io.slice/io-test.slice. A literal leading underscore
        // is doubled, so decode exactly one, regardless of controller set.
        let mut parts = path
            .split('/')
            .map(|part| part.strip_prefix('_').unwrap_or(part));
        for (end, _) in self.0.match_indices('-') {
            if parts.next().and_then(|s| s.strip_suffix(".slice")) != Some(&self.0[..end]) {
                return false;
            }
        }
        parts.next() == Some(&self.0)
            && parts.next().is_some_and(|s| s.ends_with(".scope"))
            && parts.next().is_none()
    }

    #[cfg(not(target_os = "linux"))]
    pub fn enter(self, _: bool) -> Result<(), &'static str> {
        Err("--cgroup-slice requires Linux with systemd and cgroup v2")
    }

    #[cfg(target_os = "linux")]
    pub fn enter(self, scoped: bool) -> Result<(), &'static str> {
        use rustix::io::{FdFlags, fcntl_setfd};
        use std::{
            env, fs,
            os::{fd::AsRawFd, unix::process::CommandExt},
            process::Command,
        };

        if scoped {
            let membership = fs::read_to_string("/proc/self/cgroup")
                .map_err(|_| "cannot read cgroup membership")?;
            return self
                .contains_scope(&membership)
                .then_some(())
                .ok_or("process is outside the requested cgroup v2 system slice");
        }

        // Scope mode execs in place, preserving stdin, the caller's signal
        // path and the engine's exit status. A service would start a different
        // process through PID 1. Do not resolve the executable by path again.
        let executable = fs::File::open("/proc/self/exe")
            .map_err(|_| "cannot open running executable for cgroup placement")?;
        fcntl_setfd(&executable, FdFlags::empty())
            .map_err(|_| "cannot preserve executable for cgroup placement")?;
        let mut args = env::args_os().skip(1);
        let command = args.next().ok_or("missing native command")?;
        let _ = Command::new("/usr/bin/systemd-run")
            .args([
                "--scope",
                "--collect",
                "--quiet",
                "--no-ask-password",
                "--description=SPT native process",
            ])
            .arg(format!("--slice={}", self.0))
            .arg("--")
            .arg(format!("/proc/self/fd/{}", executable.as_raw_fd()))
            .arg(command)
            .arg(REENTRY)
            .args(args)
            .exec();
        Err("cannot start systemd-run for --cgroup-slice")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checks_each_escaped_slice_component() {
        for (name, path) in [
            ("io.slice", "_io.slice"),
            ("io-test.slice", "_io.slice/io-test.slice"),
            ("io.foo-test.slice", "_io.foo.slice/_io.foo-test.slice"),
            ("bpf-firewall.slice", "bpf.slice/_bpf-firewall.slice"),
            ("bench_io.slice", "bench_io.slice"),
        ] {
            let slice = Slice::parse(name).unwrap();
            assert!(
                slice.contains_scope(&format!("0::/{path}/run-1.scope")),
                "{name}"
            );
        }
        let slice = Slice::parse("io-test.slice").unwrap();
        for wrong in [
            "__io.slice/io-test.slice",
            "_io.slice/__io-test.slice",
            "_cpu.slice/io-test.slice",
            "_io.slice/io-test2.slice",
            "user.slice/_io.slice/io-test.slice",
        ] {
            assert!(
                !slice.contains_scope(&format!("0::/{wrong}/run-1.scope")),
                "{wrong}"
            );
        }
    }

    #[test]
    fn requires_exact_system_hierarchy_and_a_scope() {
        let slice = Slice::parse("bench-io-test.slice").unwrap();
        assert!(slice.contains_scope(
            "1:cpu:/other\n0::/bench.slice/bench-io.slice/bench-io-test.slice/run-123.scope\n"
        ));
        for wrong in [
            "1:cpu:/bench.slice/bench-io.slice/bench-io-test.slice/test.scope",
            "0::/bench-io-test.slice/test.scope",
            "0::/user.slice/bench.slice/bench-io.slice/bench-io-test.slice/test.scope",
            "0::/bench.slice/bench-io.slice/bench-io-test.slice/test.service",
            "0::/bench.slice/bench-io.slice/bench-io-test.slice/test.scope/child",
        ] {
            assert!(!slice.contains_scope(wrong));
        }
    }
}
