//! `spt update`: the latest release of GitHub takes the place of this
//! executable, which has the engine in it too.
use super::*;
use spt_cli::update::Update;
use spt_release::{Asset, CHECKSUMS, Error, GitHub, MAX_CHECKSUMS, Release, Target};
use spt_web::Client;
use std::io::{self, BufRead, IsTerminal};

/// Of `--check`, if there is a newer release.
const AVAILABLE: u8 = 10;

pub fn run(args: &[String]) -> Outcome {
    let request = spt_cli::update::parse(args).map_err(argument)?;
    let rt = control()?;
    let (releases, github) =
        list(&rt, &request).map_err(|e| failure(format!("failed to list GitHub releases: {e}")))?;
    let (version, release) = spt_release::latest(releases, request.pre).ok_or_else(|| {
        failure("failed to select latest release: no matching release found".into())
    })?;
    let latest = version.to_string();
    let name = spt_release::asset_name(&latest, env::consts::OS, env::consts::ARCH);
    let name = name.map_err(failure)?;
    let build = build();
    let current = &build.version;
    let known = spt_release::parse_version(current);
    let available = known.as_ref().is_some_and(|known| version > *known);
    if request.check {
        println!("current={current} latest={latest} available={available}");
        return match available {
            true => Err((AVAILABLE, String::new())),
            false => Ok(()),
        };
    }
    if known.is_some() && !available {
        println!("spt is already up to date: current={current} latest={latest}");
        return Ok(());
    }
    let target = match &request.output {
        // That needs the checks and the question of an update.
        Some(path) if Target::running().is_ok_and(|running| running.is(path)) => {
            return Err(failure(format!(
                "{} is the running executable. Leave out --output to update it",
                path.display()
            )));
        }
        Some(_) => None,
        None => Some(target(&build)?),
    };
    if let Some(target) = target.as_ref().filter(|_| !request.yes) {
        confirm(current, &latest, target, &release).map_err(failure)?;
    }
    let archive = download(&rt, &request, &github, &release, &name).map_err(failure)?;
    let fill = |file: &mut fs::File| {
        let extracted = spt_release::extract(&name, &archive, file);
        extracted.map_err(io::Error::other)
    };
    if let Some(path) = &request.output {
        let shown = path.display();
        spt_release::write(path, fill)
            .map_err(|e| failure(format!("failed to write {shown}: {e}")))?;
        println!("Wrote spt {latest} to {shown}");
    }
    if let Some(target) = target {
        let shown = target.path().display();
        target
            .replace(fill)
            .map_err(|e| failure(format!("failed to replace {shown}: {e}")))?;
        println!(
            "Update complete: installed spt {latest} at {shown}. \
             Re-run spt to use the new version."
        );
    }
    Ok(())
}

/// The releases, and how to get their files.
fn list(rt: &Runtime, request: &Update) -> Result<(Vec<Release>, GitHub), String> {
    let github = || GitHub::new(Client::new(format!("spt/{}", env!("CARGO_PKG_VERSION"))));
    let ask = |github: &GitHub| {
        let releases = async { tokio::time::timeout(request.timeout, github.releases()).await };
        let late = |_| Error::Other(format!("no answer within {:?}", request.timeout));
        rt.block_on(releases).map_err(late).and_then(|found| found)
    };
    let anonymous = github();
    let Some(token) = &request.token else {
        let releases = ask(&anonymous).map_err(|e| e.to_string())?;
        return Ok((releases, anonymous));
    };
    let known = github().with_token(&token.value);
    if token.explicit {
        return match ask(&known) {
            Ok(releases) => Ok((releases, known)),
            Err(e @ Error::BadCredentials(_)) => {
                let name = token.name;
                Err(format!("GitHub token from {name} appears invalid: {e}"))
            }
            Err(e) => Err(e.to_string()),
        };
    }
    // An old token of the environment is no reason to fail, as anybody can
    // read the releases. It only helps against the limit.
    let limit = match ask(&anonymous) {
        Ok(releases) => return Ok((releases, anonymous)),
        Err(e @ Error::RateLimit(_)) => e,
        Err(e) => return Err(e.to_string()),
    };
    match ask(&known) {
        Ok(releases) => Ok((releases, known)),
        Err(Error::BadCredentials(_)) => {
            spt_tui::diagnostic(format!(
                "warning: {} appears invalid; ignoring it for GitHub release lookup",
                token.name
            ));
            Err(limit.to_string())
        }
        Err(e) => Err(e.to_string()),
    }
}

/// The file that an update can replace.
fn target(build: &spt_build_info::EngineBuildInfo) -> Result<Target, (u8, String)> {
    if cfg!(windows) {
        return Err(failure(
            "running-binary self-update is not enabled on Windows yet; \
             use --output <path> to download the verified release binary"
                .into(),
        ));
    }
    // Nobody could tell whether a release is newer than one without a version.
    if build.development || spt_release::parse_version(&build.version).is_none() {
        return Err(failure(format!(
            "cannot self-update this build ({}): local or snapshot build cannot self-update",
            build.version
        )));
    }
    let target = Target::running()
        .map_err(|e| failure(format!("failed to resolve current executable: {e}")))?;
    target.check().map_err(|e| {
        failure(format!(
            "cannot replace {} before downloading update: {e}. Re-run with sufficient privileges \
             (for example sudo) or use --output <path> to write the release binary elsewhere",
            target.path().display()
        ))
    })?;
    Ok(target)
}

fn confirm(current: &str, latest: &str, target: &Target, release: &Release) -> Result<(), String> {
    if !io::stdin().is_terminal() {
        return Err("non-interactive update requires --yes".into());
    }
    eprint!(
        "Update spt from {current} to {latest}?\ntarget: {}\nrelease: {}\nProceed? [y/N] ",
        target.path().display(),
        release.html_url
    );
    let mut answer = String::new();
    let read = io::stdin().lock().read_line(&mut answer);
    read.map_err(|e| format!("failed to read confirmation: {e}"))?;
    match answer.trim().to_ascii_lowercase().as_str() {
        "y" | "yes" => Ok(()),
        _ => Err("update cancelled".into()),
    }
}

/// The archive, which is the one of the release.
fn download(
    rt: &Runtime,
    request: &Update,
    github: &GitHub,
    release: &Release,
    name: &str,
) -> Result<Vec<u8>, String> {
    let find = |name: &str| {
        let asset = release.assets.iter().find(|asset| asset.name == name);
        asset.ok_or_else(|| format!("release asset {name:?} not found"))
    };
    let (archive, sums) = (find(name)?, find(CHECKSUMS)?);
    if sums.size > MAX_CHECKSUMS as u64 {
        return Err(format!("{CHECKSUMS} is too large"));
    }
    let get = async |asset: &Asset| {
        let bytes = github.download(asset).await;
        bytes.map_err(|e| format!("failed to download {}: {e}", asset.name))
    };
    let both = async { Ok::<_, String>((get(archive).await?, get(sums).await?)) };
    let both = rt.block_on(async { tokio::time::timeout(request.timeout, both).await });
    let late = |_| {
        let timeout = request.timeout;
        format!("failed to download {name}: not complete within {timeout:?}, see --timeout")
    };
    let (archive, sums) = both.map_err(late)??;
    let sums = String::from_utf8_lossy(&sums);
    spt_release::verify(name, &sums, &archive).map_err(|e| format!("{name}: {e}"))?;
    Ok(archive)
}
