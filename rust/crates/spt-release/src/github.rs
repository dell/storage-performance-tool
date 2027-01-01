//! What GitHub knows of the releases.
use crate::{CHECKSUMS, MAX_ARCHIVE, MAX_CHECKSUMS, Version};
use serde::Deserialize;
use spt_web::{Answer, Client, Get, StatusCode, Url, headers};
use std::fmt;

const API: &str = "api.github.com";
const RELEASES: &str =
    "https://api.github.com/repos/dell/storage-performance-tool/releases?per_page=100&page=1";
const MAX_PAGES: usize = 10;
/// The notes of all releases are in there.
const MAX_PAGE: usize = 64 * 1024 * 1024;
const REDIRECTS: usize = 10;

#[derive(Debug, Deserialize)]
pub struct Release {
    pub tag_name: String,
    #[serde(default)]
    pub draft: bool,
    #[serde(default)]
    pub prerelease: bool,
    #[serde(default)]
    pub html_url: String,
    #[serde(default)]
    pub assets: Vec<Asset>,
}

#[derive(Debug, Deserialize)]
pub struct Asset {
    pub name: String,
    #[serde(default)]
    pub browser_download_url: String,
    /// That of the API, which needs it for a token.
    #[serde(default)]
    pub url: String,
    #[serde(default)]
    pub size: u64,
}

#[derive(Debug, PartialEq)]
pub enum Error {
    /// What GitHub says about the time of the next request.
    RateLimit(String),
    BadCredentials(String),
    Other(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::RateLimit(when) => write!(
                f,
                "GitHub API rate limit exceeded; set SPT_GITHUB_TOKEN or GITHUB_TOKEN to raise \
                 the limit and retry ({when})"
            ),
            Self::BadCredentials(text) | Self::Other(text) => f.write_str(text),
        }
    }
}

/// A version as releases have it, without build metadata.
pub fn parse_version(text: &str) -> Option<Version> {
    let version = Version::parse(text).ok()?;
    let plain = version.build.is_empty() && !version.pre.starts_with('-');
    plain.then_some(version)
}

pub fn parse_tag(tag: &str) -> Option<Version> {
    parse_version(tag.strip_prefix('v')?)
}

/// The release with the highest version, and this version.
pub fn latest(releases: Vec<Release>, prereleases: bool) -> Option<(Version, Release)> {
    let known = releases.into_iter().filter_map(|release| {
        let version = parse_tag(&release.tag_name)?;
        let early = !version.pre.is_empty();
        let fits = !release.draft && release.prerelease == early && (prereleases || !early);
        fits.then_some((version, release))
    });
    // The first one wins if the tags of two have the same version.
    known.reduce(|best, next| if next.0 > best.0 { next } else { best })
}

/// Only the API ever gets the token.
pub struct GitHub {
    client: Client,
    token: Option<String>,
}

impl GitHub {
    pub fn new(client: Client) -> Self {
        let token = None;
        Self { client, token }
    }

    pub fn with_token(self, token: &str) -> Self {
        let token = Some(format!("Bearer {token}"));
        Self { token, ..self }
    }

    pub async fn releases(&self) -> Result<Vec<Release>, Error> {
        let other = |text: &str| Error::Other(text.to_owned());
        let headers = headers("application/vnd.github+json", self.token.as_deref());
        let mut releases = Vec::new();
        let mut page = Url::parse(RELEASES).map_err(|_| other("invalid URL"))?;
        for _ in 0..MAX_PAGES {
            let get = Get {
                url: &page,
                headers: &headers,
                most: MAX_PAGE,
                redirects: REDIRECTS,
                allowed: &|url| is_at(url, |host| host == API),
            };
            let answer = self.client.get(&get).await;
            let answer = answer.map_err(|e| Error::Other(format!("{API}: {e}")))?;
            if !answer.status.is_success() {
                return Err(refusal(&answer));
            }
            let found = serde_json::from_slice::<Vec<Release>>(&answer.body);
            releases.extend(found.map_err(|e| Error::Other(format!("{API}: {e}")))?);
            let links = answer.headers.get_all(headers::LINK).iter();
            let next = links.filter_map(|links| next(links.to_str().ok()?)).next();
            let Some(next) = next else {
                return Ok(releases);
            };
            page = page
                .join(next)
                .map_err(|_| other("invalid Link of GitHub"))?;
        }
        Err(Error::Other(format!(
            "GitHub release pagination exceeded {MAX_PAGES} pages"
        )))
    }

    /// Only what the release says about the size of a file is believed.
    pub async fn download(&self, asset: &Asset) -> Result<Vec<u8>, String> {
        let known = self.token.is_some() && !asset.url.is_empty();
        let (url, token) = match known {
            true => (&asset.url, self.token.as_deref()),
            false => (&asset.browser_download_url, None),
        };
        let url = Url::parse(url).map_err(|_| "it has no valid download URL")?;
        if known && !is_at(&url, |host| host == API) {
            return Err("its URL for a token is not one of the GitHub API".into());
        }
        let size = usize::try_from(asset.size).unwrap_or(usize::MAX);
        let most = match &*asset.name {
            CHECKSUMS => MAX_CHECKSUMS,
            _ => MAX_ARCHIVE,
        };
        let most = if size == 0 { most } else { size.min(most) };
        let get = Get {
            url: &url,
            headers: &headers("application/octet-stream", token),
            most,
            redirects: REDIRECTS,
            allowed: &|url| {
                let known = |host: &str| host == API || host == "github.com";
                is_at(url, |host| {
                    known(host) || host.ends_with(".githubusercontent.com")
                })
            },
        };
        let answer = self.client.get(&get).await.map_err(|e| e.to_string())?;
        // Another success can have a part of the file.
        if answer.status != StatusCode::OK {
            return Err(format!("HTTP {}", answer.status));
        }
        if asset.size != 0 && answer.body.len() != size {
            let got = answer.body.len();
            return Err(format!("it has {got} bytes, and the release says {size}"));
        }
        Ok(answer.body)
    }
}

fn headers<'a>(accept: &'a str, token: Option<&'a str>) -> Vec<(headers::HeaderName, &'a str)> {
    let token = token.map(|token| (headers::AUTHORIZATION, token));
    let version = headers::HeaderName::from_static("x-github-api-version");
    [(headers::ACCEPT, accept), (version, "2022-11-28")]
        .into_iter()
        .chain(token)
        .collect()
}

fn is_at(url: &Url, known: impl Fn(&str) -> bool) -> bool {
    url.scheme() == "https" && url.port().is_none() && url.host_str().is_some_and(known)
}

/// Why there are no releases.
fn refusal(answer: &Answer) -> Error {
    let header = |name: &str| {
        answer
            .headers
            .get(name)
            .and_then(|value| value.to_str().ok())
    };
    let limited = [StatusCode::FORBIDDEN, StatusCode::TOO_MANY_REQUESTS];
    let retry = header("retry-after").filter(|when| !when.is_empty());
    // A limit for short bursts only has the second one.
    let over = header("x-ratelimit-remaining") == Some("0") || retry.is_some();
    if limited.contains(&answer.status) && over {
        let reset = header("x-ratelimit-reset").filter(|when| !when.is_empty());
        return Error::RateLimit(match (reset, retry) {
            (None, Some(retry)) => format!("Retry-After={retry}"),
            (reset, _) => format!("X-RateLimit-Reset={}", reset.unwrap_or("unknown")),
        });
    }
    let body = String::from_utf8_lossy(&answer.body);
    let body: String = body.trim().chars().filter(|c| !c.is_control()).collect();
    let text = format!("GitHub API request failed: {}: {body}", answer.status);
    match answer.status {
        StatusCode::UNAUTHORIZED => Error::BadCredentials(text),
        _ => Error::Other(text),
    }
}

/// The URL of the next page.
fn next(links: &str) -> Option<&str> {
    links.split(',').find_map(|link| {
        let (url, rest) = link.trim().strip_prefix('<')?.split_once('>')?;
        let mut rest = rest.split(';').map(str::trim);
        rest.any(|part| part == r#"rel="next""#).then_some(url)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn release(tag: &str, prerelease: bool) -> Release {
        serde_json::from_value(serde_json::json!({
            "tag_name": tag, "prerelease": prerelease, "draft": tag.ends_with("99")
        }))
        .unwrap()
    }

    #[test]
    fn the_highest_version_is_the_latest() {
        let all = || {
            vec![
                release("v5.9.0", false),
                release("v5.10.1", false),
                release("v5.10.0", false),
                release("v6.0.0-rc.2", true),
                release("v6.0.0-rc.10", true),
                release("v6.0.0-alpha", true),
                // None of these counts.
                release("v6.0.0", true),
                release("v7.0.0-rc.1", false),
                release("v9.0.99", false),
                release("8.0.0", false),
                release("v8.0", false),
                release("v8.0.0+build", false),
                release("nightly", true),
            ]
        };
        let tag = |early| latest(all(), early).unwrap().1.tag_name;
        assert_eq!(
            (tag(false), tag(true)),
            ("v5.10.1".into(), "v6.0.0-rc.10".into())
        );
        assert!(latest(vec![release("v1.0.0-a", true)], false).is_none());
    }

    #[test]
    fn a_link_names_the_next_page() {
        let links =
            r#"<https://a/1>; rel="prev", <https://a/3>; rel="next", <https://a/9>; rel="last""#;
        assert_eq!(next(links), Some("https://a/3"));
        assert_eq!(next(r#"<https://a/1>; rel="last""#), None);
        assert_eq!(next(""), None);
    }

    #[test]
    fn a_refusal_says_what_to_do() {
        let answer = |status: u16, headers: &[(&'static str, &str)]| {
            let headers = headers.iter().map(|(name, value)| {
                let name = headers::HeaderName::from_static(name);
                (name, value.parse().unwrap())
            });
            refusal(&Answer {
                status: StatusCode::from_u16(status).unwrap(),
                headers: headers.collect(),
                body: b" {\"message\": \"no\"}\n".to_vec(),
            })
        };
        let limit = |when: &str| Error::RateLimit(when.into());
        let empty = ("x-ratelimit-remaining", "0");
        assert_eq!(
            answer(403, &[empty, ("x-ratelimit-reset", "17")]),
            limit("X-RateLimit-Reset=17")
        );
        assert_eq!(
            answer(429, &[("retry-after", "60")]),
            limit("Retry-After=60")
        );
        assert_eq!(answer(429, &[empty]), limit("X-RateLimit-Reset=unknown"));
        let text = |status| format!("GitHub API request failed: {status}: {{\"message\": \"no\"}}");
        assert_eq!(answer(403, &[]), Error::Other(text("403 Forbidden")));
        assert_eq!(answer(404, &[empty]), Error::Other(text("404 Not Found")));
        assert_eq!(
            answer(401, &[]),
            Error::BadCredentials(text("401 Unauthorized"))
        );
    }
}
