//! Find the launch script and the scenario in the folder of an archived run.
use crate::{Problem, class, problem, shell::Word, vars};
use percent_encoding::percent_decode_str;
use regex_lite::Regex;
use std::{collections::BTreeMap, sync::LazyLock};
use url::Url;

/// What a replay needs of an archived run.
pub struct Archive {
    pub folder: Url,
    pub script: String,
    pub scenario: String,
    pub(crate) launch: Launch,
    pub(crate) source: Vec<u8>,
}

/// What the launch script of a run tells about it.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Launch {
    /// The values of credentials are not in there.
    pub exports: BTreeMap<String, String>,
    pub scenario: String,
    pub output_path: String,
    /// The addresses of the storage and of the workers.
    pub nodes: Vec<String>,
    pub clients: Vec<String>,
    /// Options of the engine that a replay leaves out.
    pub ignored: Vec<String>,
}

fn pattern(text: &str) -> Regex {
    Regex::new(text).expect("a valid pattern")
}

/// Read the folder `from` with `get`, which gives the content of a URL.
pub fn fetch(
    from: &str,
    mut get: impl FnMut(&Url) -> Result<Vec<u8>, Problem>,
) -> Result<Archive, Problem> {
    let folder = folder(from)?;
    let mut get = |url: &Url, what: &str| {
        get(url).map_err(|e| problem(e.class, format!("fetch {what}: {}", e.text)))
    };
    let listing = get(&folder, "folder listing")?;
    let links = links(&String::from_utf8_lossy(&listing));
    let (url, script) = resolve(&folder, pick_script(&links)?)?;
    let text = get(&url, &format!("run script {script}"))?;
    let launch = Launch::parse(&String::from_utf8_lossy(&text))?;
    let (url, scenario) = resolve(&folder, pick_scenario(&links, &launch.scenario)?)?;
    let source = get(&url, &format!("scenario {scenario}"))?;
    Ok(Archive {
        folder,
        script,
        scenario,
        launch,
        source,
    })
}

fn folder(from: &str) -> Result<Url, Problem> {
    let refuse = |text: String| problem(class::SOURCE_URL, text);
    let from = from.trim();
    if from.is_empty() {
        return Err(refuse("--from URL is required".into()));
    }
    let url = Url::parse(from).map_err(|e| refuse(format!("invalid --from URL: {e}")))?;
    let mut url = match url.scheme() {
        "http" | "https" => url,
        scheme => {
            let text = format!("unsupported replay URL scheme {scheme:?}; use http or https");
            return Err(refuse(text));
        }
    };
    // Reports have the URL in them.
    if !url.username().is_empty() || url.password().is_some() {
        return Err(refuse("--from must not contain credentials".into()));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(refuse(
            "--from must be the URL of a folder, without ? or #".into(),
        ));
    }
    if !url.path().ends_with('/') {
        url.set_path(&format!("{}/", url.path()));
    }
    Ok(url)
}

/// The links in the listing of a folder.
fn links(html: &str) -> Vec<String> {
    static HREF: LazyLock<Regex> = LazyLock::new(|| pattern(r#"(?i)href\s*=\s*["']?([^"'>\s]+)"#));
    let found = HREF.captures_iter(html).map(|link| link[1].to_owned());
    let mut links: Vec<_> = found
        .filter(|link| link != "../" && !link.starts_with('#'))
        .collect();
    links.sort_unstable();
    links.dedup();
    links
}

fn base_name(path: &str) -> &str {
    let path = path.trim_end_matches('/');
    path.rsplit_once('/').map_or(path, |(_, name)| name)
}

/// The name without its extension, and that in lower case.
fn split_name(name: &str) -> (&str, String) {
    name.rsplit_once('.')
        .map_or((name, String::new()), |(stem, ext)| {
            (stem, ext.to_ascii_lowercase())
        })
}

fn names(links: &[&String]) -> String {
    let names: Vec<_> = links.iter().map(|link| base_name(link)).collect();
    names.join(", ")
}

fn pick_script(links: &[String]) -> Result<&str, Problem> {
    let is_script = |link: &&String| split_name(base_name(link)).1 == "sh";
    let all: Vec<_> = links.iter().filter(is_script).collect();
    let runs = |link: &&&String| base_name(link).to_lowercase().contains("run");
    let named: Vec<_> = all.iter().filter(runs).copied().collect();
    match (&named[..], &all[..]) {
        ([one], _) | ([], [one]) => Ok(one),
        ([], []) => Err(problem(
            class::NO_RUN_SCRIPT,
            "no .sh run script found in replay folder",
        )),
        ([], _) => Err(problem(
            class::AMBIGUOUS_RUN_SCRIPT,
            format!("multiple shell script candidates found: {}", names(&all)),
        )),
        _ => Err(problem(
            class::AMBIGUOUS_RUN_SCRIPT,
            format!("multiple run script candidates found: {}", names(&named)),
        )),
    }
}

fn pick_scenario<'a>(links: &'a [String], path: &str) -> Result<&'a str, Problem> {
    let wanted = base_name(path.trim());
    let (stem, mut kind) = split_name(wanted);
    if kind.is_empty() {
        kind = "json".into();
    }
    let same = |link: &&String| split_name(base_name(link)).1 == kind;
    let candidates: Vec<_> = links.iter().filter(same).collect();
    if candidates.is_empty() {
        return Err(problem(
            class::NO_SCENARIO,
            format!("no {kind} scenario artifact found in replay folder"),
        ));
    }
    if let Some(link) = candidates.iter().find(|link| base_name(link) == wanted) {
        return Ok(link);
    }
    // A run keeps its scenario under the name of its results.
    let prefix = format!("{stem}.result.");
    let of_result = |link: &&&String| base_name(link).starts_with(&prefix);
    let of_result: Vec<_> = candidates
        .into_iter()
        .filter(|link| of_result(&link))
        .collect();
    match &of_result[..] {
        [link] => Ok(link),
        [] => Err(problem(
            class::SCENARIO_NOT_FOUND,
            format!("scenario {wanted} was not found in replay folder"),
        )),
        several => Err(problem(
            class::SCENARIO_NOT_FOUND,
            format!(
                "multiple scenario candidates match {wanted}: {}",
                names(several)
            ),
        )),
    }
}

/// The URL of a file in the folder, and its name.
fn resolve(folder: &Url, link: &str) -> Result<(Url, String), Problem> {
    let escapes = || {
        let text = format!("artifact link {link:?} escapes replay folder");
        problem(class::ESCAPED_LINK, text)
    };
    // A name can have a colon and is no scheme because of it.
    let whole = link.contains("://") || link.starts_with('/');
    let url = match whole {
        true => folder.join(link),
        false => folder.join(&format!("./{link}")),
    };
    let url = url.map_err(|_| escapes())?;
    let rest = url.path().strip_prefix(folder.path());
    let here = (url.origin() == folder.origin()).then_some(rest).flatten();
    let rest = here.ok_or_else(escapes)?;
    let rest = percent_decode_str(rest).decode_utf8_lossy();
    if rest.split(['/', '\\']).any(|part| part == "..") || !url.username().is_empty() {
        return Err(escapes());
    }
    let name = base_name(&rest).to_owned();
    if name.is_empty() || rest.ends_with('/') || name.chars().any(char::is_control) {
        let text = format!("artifact link {link:?} does not name a file");
        return Err(problem(class::BAD_LINK, text));
    }
    Ok((url, name))
}

fn list(text: &str) -> Vec<String> {
    let all = text.split(',').map(str::trim);
    all.filter(|one| !one.is_empty())
        .map(str::to_owned)
        .collect()
}

impl Launch {
    fn parse(script: &str) -> Result<Self, Problem> {
        static FLAG: LazyLock<Regex> =
            LazyLock::new(|| pattern(r#"(?:^|[\s"'=;(])--((?:storage|load)(?:-[A-Za-z0-9_]+)+)"#));
        let is_export = |line: &&str| line.split_whitespace().next() == Some("export");
        let lines = script
            .lines()
            .filter(|line| !line.trim_start().starts_with('#'));
        let lines: Vec<_> = lines.collect();
        let mut exports = BTreeMap::new();
        for line in lines.iter().copied().filter(is_export) {
            for (name, value) in assignments(line) {
                // A shell knows only those from before.
                let known = |name: &str| {
                    let value = exports.get(name).cloned();
                    Some(value.unwrap_or_else(|| format!("${{{name}}}")))
                };
                let value = vars::expand(&value, known);
                exports.insert(name, value);
            }
        }
        let expand = |text: &str| vars::expand(text, |name| exports.get(name).cloned());
        let whole = expand(&lines.join("\n"));
        let value = |names: &str| {
            let option = pattern(&format!(r"--(?:{names})\s*=?\s*([^\s]+)"));
            let found = option.captures(&whole);
            let found = found.map(|found| found[1].trim_matches(['"', '\'']).to_owned());
            found.unwrap_or_default()
        };
        let launch = Self {
            scenario: value("test-scenario-file|run-scenario|test-scenario"),
            output_path: value("item-output-path"),
            nodes: list(&value("storage-net-node-addrs")),
            clients: list(&value("storage-driver-addrs")),
            ignored: Vec::new(),
            exports: BTreeMap::new(),
        };
        // An option that a variable holds counts where the variable is used.
        let mut ignored = Vec::new();
        for line in lines.iter().filter(|line| !is_export(line)) {
            for found in FLAG.captures_iter(&expand(line)) {
                let name = format!("--{}", &found[1]);
                let used = ["--storage-net-node-addrs", "--storage-driver-addrs"];
                if !used.contains(&&*name) && !ignored.contains(&name) {
                    ignored.push(name);
                }
            }
        }
        if launch.scenario.is_empty() {
            return Err(problem(
                class::NO_SCENARIO_IN_SCRIPT,
                "run script does not reference a scenario file",
            ));
        }
        Ok(Self {
            exports,
            ignored,
            ..launch
        })
    }
}

/// The variables that a line exports.
fn assignments(line: &str) -> Vec<(String, String)> {
    let line = line.trim();
    let line = line.strip_prefix("export").unwrap_or(line).trim_start();
    let pair = |text: &str| {
        let (name, value) = text.split_once('=')?;
        let value = match vars::is_secret_name(name) {
            true => vars::secret(name),
            false => value.to_owned(),
        };
        vars::is_name(name).then(|| (name.to_owned(), value))
    };
    let words = crate::shell::words(line).unwrap_or_else(|| vec![Word::Text(line.to_owned())]);
    let pairs = words.iter().map_while(|word| match word {
        Word::Text(text) => pair(text),
        _ => None,
    });
    pairs.collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strings(list: &[&str]) -> Vec<String> {
        list.iter().map(|one| (*one).to_owned()).collect()
    }

    #[test]
    fn a_launch_script_is_read() {
        let launch = Launch::parse(
            r#"#!/bin/bash
            export DATA_NODE=192.0.2.1
            export  RUN_TIME="60"  # seconds
            export S3_SECRET_KEY='abc' OPTIONS="--load-op-limit-rate=5 --storage-auth-uid=me"
            export NODES=$DATA_NODE,192.0.2.2
            export BAD=`date`
            # export --storage-region=x
            java -jar mongoose.jar $OPTIONS --load-op-limit-rate=5 \
              --storage-net-node-addrs=${NODES} --storage-driver-addrs a,b --item-output-path="/old" \
              --test-scenario-file="scenarios/max.json"
            "#,
        )
        .unwrap();
        assert_eq!(launch.scenario, "scenarios/max.json");
        assert_eq!(launch.output_path, "/old");
        assert_eq!(launch.nodes, strings(&["192.0.2.1", "192.0.2.2"]));
        assert_eq!(launch.clients, strings(&["a", "b"]));
        let ignored = ["--load-op-limit-rate", "--storage-auth-uid"];
        assert_eq!(launch.ignored, strings(&ignored));
        let export = |name| launch.exports.get(name).map(String::as_str);
        assert_eq!(export("RUN_TIME"), Some("60"));
        assert_eq!(export("BAD"), Some("`date`"));
        assert!(!format!("{launch:?}").contains("abc"));
        let error = Launch::parse("# --run-scenario=a.js\njava $B").unwrap_err();
        assert_eq!(error.class, class::NO_SCENARIO_IN_SCRIPT);
    }

    #[test]
    fn links_lead_to_files_of_the_folder() {
        let html = r##"<a href="../">Up</a><a HREF='run.sh'>run.sh</a> <a href=b.json>x</a><a href="#x"><a href="b.json">"##;
        assert_eq!(links(html), strings(&["b.json", "run.sh"]));
        let base = folder("http://192.0.2.1:80/runs/a%20b").unwrap();
        assert_eq!(base.as_str(), "http://192.0.2.1/runs/a%20b/");
        for (link, name) in [
            ("run.sh", "run.sh"),
            ("./x%20y.sh", "x y.sh"),
            ("a.result.06:07:08.json", "a.result.06:07:08.json"),
            ("/runs/a%20b/run.sh", "run.sh"),
            ("http://192.0.2.1/runs/a%20b/c/run.sh", "run.sh"),
        ] {
            assert_eq!(resolve(&base, link).unwrap().1, name, "{link}");
        }
        for link in [
            "../run.sh",
            "%2e%2e/run.sh",
            "x/%2e%2e%2frun.sh",
            "/runs/run.sh",
            "https://192.0.2.1/runs/a%20b/run.sh",
            "//192.0.2.9/runs/a%20b/run.sh",
        ] {
            assert_eq!(
                resolve(&base, link).unwrap_err().class,
                class::ESCAPED_LINK,
                "{link}"
            );
        }
        assert_eq!(resolve(&base, "c/").unwrap_err().class, class::BAD_LINK);
        for from in [
            "",
            "ftp://192.0.2.1/",
            "runs/",
            "http://a:b@192.0.2.1/",
            "http://192.0.2.1/?x",
        ] {
            assert_eq!(folder(from).unwrap_err().class, class::SOURCE_URL, "{from}");
        }
    }

    #[test]
    fn one_script_and_one_scenario_are_picked() {
        let pick = |links: &[&str]| pick_script(&strings(links)).map(str::to_owned);
        assert_eq!(pick(&["a.sh", "x/my-RUN.sh"]).unwrap(), "x/my-RUN.sh");
        assert_eq!(pick(&["a.SH", "b.json"]).unwrap(), "a.SH");
        assert_eq!(pick(&["a.json"]).unwrap_err().class, class::NO_RUN_SCRIPT);
        for links in [["a.sh", "b.sh"], ["run1.sh", "run2.sh"]] {
            assert_eq!(pick(&links).unwrap_err().class, class::AMBIGUOUS_RUN_SCRIPT);
        }
        let pick = |links: &[&str], path| pick_scenario(&strings(links), path).map(str::to_owned);
        assert_eq!(pick(&["a.json", "b.json"], "x/b.json").unwrap(), "b.json");
        assert_eq!(
            pick(&["b.result.1.js", "a.js"], "b.js").unwrap(),
            "b.result.1.js"
        );
        assert_eq!(
            pick(&["b.json"], "b").unwrap_err().class,
            class::SCENARIO_NOT_FOUND
        );
        assert_eq!(
            pick(&["b.js"], "b.json").unwrap_err().class,
            class::NO_SCENARIO
        );
        let several = pick(&["b.result.1.js", "b.result.2.js"], "b.js").unwrap_err();
        assert_eq!(
            several.text,
            "multiple scenario candidates match b.js: b.result.1.js, b.result.2.js"
        );
    }
}
