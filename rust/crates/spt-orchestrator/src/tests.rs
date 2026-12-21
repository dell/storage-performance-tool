use super::{
    Payload,
    Platform::{self, LinuxAmd64, LinuxArm64},
};
use aws_lc_rs::digest::{SHA256, digest};
use flate2::{Compression, write::GzEncoder};
use spt_build_info::EngineBuildInfo;
use std::io::{Read, Write};

const VERSION: &str = "6.0.0-alpha.0";
const ASSET: &str = "spt-6.0.0-alpha.0-linux-amd64.gz";

pub(super) fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(bytes).unwrap();
    encoder.finish().unwrap()
}

fn sha(data: &[u8]) -> String {
    hex::encode(digest(&SHA256, data))
}

pub(super) fn elf(machine: u8) -> Vec<u8> {
    let mut bytes = vec![0; 128];
    bytes[..7].copy_from_slice(b"\x7fELF\x02\x01\x01");
    bytes[16] = 3;
    bytes[18] = machine;
    bytes
}

pub(super) fn build() -> EngineBuildInfo {
    EngineBuildInfo {
        schema_version: 2,
        product: "spt-engine".into(),
        version: VERSION.into(),
        revision: "a".repeat(40),
        build_time: "2026-12-20T00:00:00Z".into(),
        development: false,
        source_dirty: Some(false),
        target: "x86_64-unknown-linux-gnu".into(),
        features: vec!["s3".into()],
    }
}

fn payload(data: &[u8]) -> Result<Payload, &'static str> {
    Payload::release(
        LinuxAmd64,
        VERSION,
        &format!("{}  {ASSET}\n", sha(data)),
        data,
    )
}

#[test]
fn platforms_select_exact_linux_assets() {
    for (host, platform, arch) in [
        ("Linux x86_64\n", LinuxAmd64, "amd64"),
        ("Linux amd64", LinuxAmd64, "amd64"),
        ("Linux aarch64", LinuxArm64, "arm64"),
        ("Linux arm64", LinuxArm64, "arm64"),
    ] {
        assert_eq!(Platform::from_uname(host), Ok(platform));
        assert_eq!(
            platform.release_name("5.10.4").unwrap(),
            format!("spt-5.10.4-linux-{arch}.gz")
        );
    }
    for host in [
        "Darwin arm64",
        "Linux arm",
        "Linux x86_64\nother",
        "",
        "Linux",
    ] {
        assert!(Platform::from_uname(host).is_err());
    }
    for invalid in ["../../bad", "6.0.0+local", "6.0.0-rc.1+build", "6.0.0--rc"] {
        assert!(LinuxAmd64.release_name(invalid).is_err(), "{invalid}");
    }
    assert_eq!(
        LinuxAmd64.release_name("6.0.0-rc-1").unwrap(),
        "spt-6.0.0-rc-1-linux-amd64.gz"
    );
}

#[test]
fn exact_unique_checksum_required_before_decoding() {
    let archive = gzip(&elf(62));
    let hash = sha(&archive).to_uppercase();
    let valid = format!("{hash} *{ASSET}\r\n");
    let run = |sums: &str| Payload::release(LinuxAmd64, VERSION, sums, &archive);
    assert!(run(&valid).is_ok());
    let spaced = format!("{hash}\u{00a0}*{ASSET}\n");
    assert_eq!(
        run(&format!("{valid}{spaced}")).err(),
        Some("ambiguous worker archive checksum")
    );
    assert!(run(&spaced).is_ok());
    assert!(run(&format!("{hash} {ASSET}.extra\n{valid}")).is_ok());
    for bad in [
        String::new(),
        format!("{valid}{valid}"),
        format!("{hash} {ASSET}.extra"),
        format!("{hash} {ASSET} extra"),
        format!("bad {ASSET}"),
        format!("{} {ASSET}", sha(b"bad")),
    ] {
        assert!(run(&bad).is_err());
    }
    assert_eq!(
        Payload::release(LinuxAmd64, VERSION, &valid, b"not a gzip").err(),
        Some("worker archive checksum mismatch")
    );
}

#[test]
fn archive_and_checksum_input_caps_are_inclusive() {
    const MIB: usize = 1024 * 1024;
    let archive = gzip(&elf(62));
    let mut sums = format!("{}  {ASSET}\n", sha(&archive));
    sums.push_str(&"\n".repeat(MIB - sums.len()));
    assert!(Payload::release(LinuxAmd64, VERSION, &sums, &archive).is_ok());
    sums.push('\n');
    assert_eq!(
        Payload::release(LinuxAmd64, VERSION, &sums, &archive).err(),
        Some("worker release asset too large")
    );

    // At the compressed limit proceed to checksum validation. One more byte
    // must be refused before hashing or attempting to decode the archive.
    let bytes = vec![0; 100 * MIB + 1];
    assert_eq!(
        Payload::release(LinuxAmd64, VERSION, "", &bytes[..100 * MIB]).err(),
        Some("missing worker archive checksum")
    );
    assert_eq!(
        Payload::release(LinuxAmd64, VERSION, "", &bytes).err(),
        Some("worker release asset too large")
    );
}

#[test]
fn archive_integrity_and_elf_platform_are_independent() {
    let archive = gzip(&elf(62));
    let mut corrupt = archive.clone();
    let last = corrupt.len() - 1;
    corrupt[last] ^= 1;
    for bad in [
        gzip(&[]),
        gzip(&[0; 64]),
        gzip(&elf(183)),
        archive[..last].to_vec(),
        corrupt,
        [archive.clone(), archive].concat(),
    ] {
        assert!(payload(&bad).is_err());
    }
    let arm = gzip(&elf(183));
    let sums = format!(
        "{} {}",
        sha(&arm),
        LinuxArm64.release_name(VERSION).unwrap()
    );
    assert!(Payload::release(LinuxArm64, VERSION, &sums, &arm).is_ok());
}

#[test]
fn transport_rewinds_and_checks_executable_separately_from_archive_and_build() {
    let mut binary = elf(62);
    let archive = gzip(&binary);
    let mut candidate = payload(&archive).unwrap();
    for _ in 0..2 {
        let mut bytes = Vec::new();
        candidate.reader().unwrap().read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, binary);
    }
    let digest = sha(&binary);
    assert_eq!(candidate.sha256(), digest);
    binary.push(0);
    for bad in [
        sha(&binary),
        sha(&archive),
        format!("{digest}  spt"),
        String::new(),
    ] {
        assert!(candidate.match_digest(&bad).is_err());
    }
    let matched = || candidate.match_digest(&format!("{digest}\n")).unwrap();
    let record = build();
    let json = |record: &EngineBuildInfo| serde_json::to_vec(record).unwrap();
    assert_eq!(matched().verify_build(&json(&record)).unwrap(), record);
    for changed in [
        EngineBuildInfo {
            target: "aarch64-unknown-linux-gnu".into(),
            ..build()
        },
        EngineBuildInfo {
            development: true,
            ..build()
        },
        EngineBuildInfo {
            version: "6.0.1".into(),
            ..build()
        },
        EngineBuildInfo {
            schema_version: 1,
            ..build()
        },
        EngineBuildInfo {
            source_dirty: None,
            ..build()
        },
        EngineBuildInfo {
            revision: "short".into(),
            ..build()
        },
    ] {
        assert!(matched().verify_build(&json(&changed)).is_err());
    }
    assert!(matched().verify_build(b"{}").is_err());
    assert!(matched().verify_build(&[b' '; 16385]).is_err());
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
#[test]
fn current_executable_and_expected_build_must_both_match() {
    let (platform, other, target) = if cfg!(target_arch = "x86_64") {
        (LinuxAmd64, LinuxArm64, "x86_64-unknown-linux-gnu")
    } else {
        (LinuxArm64, LinuxAmd64, "aarch64-unknown-linux-gnu")
    };
    let mut record = EngineBuildInfo {
        target: target.into(),
        development: true,
        ..build()
    };
    assert_eq!(
        Payload::current(other, record.clone()).err(),
        Some("controller executable does not match the Linux worker platform")
    );
    let mut archived = record.clone();
    archived.source_dirty = None;
    assert_eq!(
        Payload::current(platform, archived).err(),
        Some("self-staging requires a complete native controller build record")
    );
    let candidate = Payload::current(platform, record.clone()).unwrap();
    let digest = candidate.sha256();
    let verify = |r: &EngineBuildInfo| {
        candidate
            .match_digest(&digest)
            .unwrap()
            .verify_build(&serde_json::to_vec(r).unwrap())
    };
    assert_eq!(verify(&record).unwrap(), record);
    record.features.clear();
    assert!(verify(&record).is_err());
}
