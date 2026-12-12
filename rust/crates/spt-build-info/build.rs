use std::process::Command;

fn main() {
    println!("cargo:rerun-if-env-changed=SOURCE_DATE_EPOCH");
    println!("cargo:rerun-if-env-changed=SPT_BUILD_VERSION");
    println!("cargo:rerun-if-env-changed=SPT_BUILD_REVISION");
    println!("cargo:rerun-if-env-changed=SPT_BUILD_RELEASE");
    if let Some(git_dir) = git_output(&["rev-parse", "--git-dir"]) {
        println!("cargo:rerun-if-changed={git_dir}/HEAD");
        if let Some(ref_path) = git_output(&["symbolic-ref", "-q", "HEAD"]) {
            println!("cargo:rerun-if-changed={git_dir}/{ref_path}");
        }
    }

    let target = std::env::var("TARGET").unwrap_or_else(|_| "unknown".to_string());
    println!("cargo:rustc-env=SPT_TARGET_TRIPLE={target}");

    let revision = std::env::var("SPT_BUILD_REVISION")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| git_output(&["rev-parse", "--short=12", "HEAD"]))
        .unwrap_or_else(|| "unknown".to_string());
    println!("cargo:rustc-env=SPT_GIT_REVISION={revision}");

    let dirty = git_output(&["status", "--porcelain"])
        .map(|out| (!out.trim().is_empty()).to_string())
        .unwrap_or_else(|| "unknown".to_string());
    println!("cargo:rustc-env=SPT_SOURCE_DIRTY={dirty}");

    // Derive deterministic build timestamp from SOURCE_DATE_EPOCH or git commit timestamp.
    let build_time = std::env::var("SOURCE_DATE_EPOCH")
        .ok()
        .and_then(|s| s.parse::<i64>().ok())
        .map(format_unix_utc)
        .or_else(|| git_output(&["show", "-s", "--format=%cI", "HEAD"]))
        .unwrap_or_else(|| "1970-01-01T00:00:00Z".to_string());
    println!("cargo:rustc-env=SPT_BUILD_TIME={build_time}");

    let is_release = std::env::var("SPT_BUILD_RELEASE")
        .map(|v| v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    println!("cargo:rustc-env=SPT_DEVELOPMENT={}", (!is_release));
}

fn git_output(args: &[&str]) -> Option<String> {
    let out = Command::new("git").args(args).output().ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8(out.stdout).ok()?;
    Some(s.trim().to_string())
}

fn format_unix_utc(secs: i64) -> String {
    // Civil date from days since Unix epoch (Howard Hinnant's algorithm).
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let hour = rem / 3600;
    let minute = (rem % 3600) / 60;
    let second = rem % 60;

    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };

    format!("{year:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:{second:02}Z")
}
