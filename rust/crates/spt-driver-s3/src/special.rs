//! Steps that work with the tags of objects, or with their versions. Few do,
//! and only they come here.

use crate::{
    Client, Object, RequestError, encode,
    list::{Body, next, reader},
    signing::{Extended, Payload, Query},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use md5::{Digest, Md5};
use quick_xml::{
    escape::{resolve_predefined_entity, unescape},
    events::Event,
};
use spt_core::versions;
use spt_http::Visitor;
use std::{fmt::Display, time::SystemTime};

#[derive(Default)]
pub(super) struct Special {
    /// The path of an object can end with `~version`, and does so after every
    /// answer that names one.
    pub versions: bool,
    /// The requests are for the tags of the objects.
    pub tags: Option<Tags>,
}

/// What a request puts on an object.
pub(super) struct Tags {
    document: String,
    md5: String,
}

impl Tags {
    /// The texts are those of an XML document already, as in v5.
    pub fn new(all: &[(&str, String)]) -> Result<Self, String> {
        let mut document = String::from(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Tagging xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n\t<TagSet>\n",
        );
        for (name, value) in all {
            let forbidden = |c: char| {
                c == '<'
                    || (c < ' ' && !"\t\r\n".contains(c))
                    || matches!(c, '\u{fffe}' | '\u{ffff}')
            };
            for text in [*name, value] {
                if text.contains(forbidden) || text.contains("]]>") || unescape(text).is_err() {
                    return Err(format!(
                        "storage.object.tagging.tags.{} cannot be in an XML document, which has &lt; and &amp; for < and &",
                        name.escape_debug()
                    ));
                }
            }
            document.push_str(&format!(
                "\t\t<Tag><Key>{name}</Key><Value>{value}</Value></Tag>\n"
            ));
        }
        document.push_str("\t</TagSet>\n</Tagging>\n");
        let md5 = STANDARD.encode(Md5::digest(&document));
        Ok(Self { document, md5 })
    }
}

/// A request for the tags of an object, with those that it puts there.
#[derive(Clone, Copy)]
struct Tagged<'a> {
    tags: Option<&'a Tags>,
    query: Query<'a>,
}

impl Payload for Tagged<'_> {
    const EXTRA: bool = true;
    const WHOLE: bool = false;

    fn length(&self) -> usize {
        self.tags.map_or(0, |tags| tags.document.len())
    }

    fn signed(&self) -> impl Display {
        match self.tags {
            Some(_) => "content-md5;host;x-amz-content-sha256;x-amz-date",
            None => "host;x-amz-content-sha256;x-amz-date",
        }
    }

    fn document(&self) -> Option<&str> {
        self.tags.map(|tags| &*tags.md5)
    }

    fn query(&self) -> Option<Query<'_>> {
        Some(self.query)
    }
}

/// The version that an answer names.
#[derive(Default)]
pub struct Named(Option<String>);

impl Visitor for Named {
    fn header(&mut self, name: &str, raw: &[u8]) {
        if name.eq_ignore_ascii_case("x-amz-version-id") {
            self.0 = Some(String::from_utf8_lossy(raw.trim_ascii()).into_owned());
        }
    }
    fn body(&mut self, _: &[u8]) {}
}

impl Named {
    /// Have `path` name this version of the object at its first `end` bytes.
    /// It has to be one that an item list can have.
    pub fn name(self, path: &mut String, end: usize) -> Result<(), RequestError> {
        let Some(version) = self.0.filter(|version| !version.is_empty()) else {
            return Ok(());
        };
        let foreign = |c: char| c.is_control() || matches!(c, '/' | ',' | '\u{fffd}');
        if version.contains(foreign) {
            return Err(RequestError::Unnamed);
        }
        path.truncate(end);
        versions::add(path, &version);
        Ok(())
    }
}

/// What a bucket says about the versions of its objects.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Versioning {
    Enabled,
    Suspended,
    /// It never had any.
    Never,
    /// A status that S3 does not have.
    Other(String),
    /// Nothing that is certain.
    Unreadable,
}

const ENABLE: &str = "<VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Status>Enabled</Status></VersioningConfiguration>";

impl Versioning {
    fn parse(text: &[u8]) -> Self {
        let text = std::str::from_utf8(text).ok();
        match text.and_then(status) {
            None => Self::Unreadable,
            Some(status) => match status.trim() {
                "" => Self::Never,
                "Enabled" => Self::Enabled,
                "Suspended" => Self::Suspended,
                other => Self::Other(other.to_owned()),
            },
        }
    }
}

/// The status in a whole document of the right kind, and an empty one if it
/// has none.
fn status(text: &str) -> Option<String> {
    let mut reader = reader(text);
    let (mut depth, mut ended, mut inside) = (0, false, false);
    let mut status: Option<String> = None;
    loop {
        let part = match next(&mut reader)? {
            Event::Start(tag) => {
                let name = tag.local_name().into_inner();
                depth += 1;
                if ended || inside || (depth == 1 && name != "VersioningConfiguration") {
                    return None;
                }
                if depth == 2 && name == "Status" {
                    inside = true;
                    if status.replace(String::new()).is_some() {
                        return None;
                    }
                }
                continue;
            }
            Event::End(_) => {
                inside = false;
                depth -= 1;
                ended = depth == 0;
                continue;
            }
            Event::Text(text) => text.xml10_content(),
            Event::CData(text) => text.xml10_content(),
            Event::GeneralRef(name) => match name.resolve_char_ref().ok()? {
                Some(c) => c.to_string().into(),
                None => resolve_predefined_entity(&name)?.into(),
            },
            Event::Decl(_) | Event::PI(_) | Event::Comment(_) => continue,
            Event::Eof if ended => return Some(status.unwrap_or_default()),
            Event::Eof | Event::Empty(_) | Event::DocType(_) => return None,
        };
        if inside {
            status.as_mut()?.push_str(&part);
        } else if depth == 0 && !part.trim_ascii().is_empty() {
            return None;
        }
    }
}

impl Client {
    /// Whether the requests about objects need [Self::request_special].
    #[inline]
    pub fn is_special(&self) -> bool {
        self.config.special.is_some()
    }

    /// The part of `path` that names the object, and the version that it names
    /// after that.
    pub fn divide<'a>(&self, path: &'a str) -> (&'a str, &'a str) {
        if self.config.versions() {
            versions::split(path)
        } else {
            (path, "")
        }
    }

    /// Like [Self::request_typed], for the tags of the object if the step is
    /// about those. Without a `version`, `path` can name one. It does so
    /// afterwards, if the answer does. A PUT without tags creates the object,
    /// whose name can have any form.
    pub async fn request_special<const ACQUIRED: bool>(
        &mut self,
        method: &str,
        path: &mut String,
        version: &str,
        body: &[u8],
    ) -> Result<u64, RequestError> {
        let special = self.config.special.clone().unwrap_or_default();
        let creates = method == "PUT" && special.tags.is_none();
        let (object, version) = if creates || !version.is_empty() {
            (&**path, version)
        } else {
            self.divide(path)
        };
        let end = object.len();
        let mut named = Named::default();
        let bytes = if let Some(tags) = &special.tags {
            let tags = (method == "PUT").then_some(tags);
            self.request_tags::<ACQUIRED>(method, object, version, tags, &mut named)
                .await?
        } else {
            let object = Object {
                version,
                ..Object::plain(object)
            };
            self.request_object::<ACQUIRED>(method, object, body, &mut named)
                .await?
        };
        if special.versions {
            named.name(path, end)?;
        }
        Ok(bytes)
    }

    /// As in v5, tags do not count as bytes.
    async fn request_tags<const ACQUIRED: bool>(
        &mut self,
        method: &str,
        path: &str,
        version: &str,
        tags: Option<&Tags>,
        visit: &mut impl Visitor,
    ) -> Result<u64, RequestError> {
        if self
            .prepare_path(method, path, &[])
            .map_err(|_| RequestError::Transport)?
        {
            return Err(RequestError::Transport);
        }
        self.acquire::<ACQUIRED>().await?;
        self.query.clear();
        self.query.push_str("tagging=");
        let resource = if version.is_empty() {
            ("?tagging", "")
        } else {
            self.query.push_str("&versionId=");
            encode::<false>(version, &mut self.query);
            ("?tagging&versionId=", version)
        };
        let payload = Tagged {
            tags,
            query: Query {
                encoded: &self.query,
                resource,
            },
        };
        self.signer.headers(
            &self.credentials,
            method,
            &self.path,
            payload,
            SystemTime::now(),
            &mut self.head,
        );
        let body = tags.map_or("", |tags| &tags.document).as_bytes();
        let response = self.exchange(body, visit).await?;
        Self::transferred(method, &[], response).map(|_| 0)
    }

    /// What `/bucket` says about the versions of its objects.
    pub async fn versioning(&mut self, bucket: &str) -> Result<Versioning, RequestError> {
        let mut body = Body::default();
        match self.about_versions("GET", bucket, &[], &mut body).await? {
            200..300 => Ok(body
                .text()
                .map_or(Versioning::Unreadable, Versioning::parse)),
            status => Err(RequestError::Http(status)),
        }
    }

    /// Have `/bucket` keep every version of its objects from now on.
    pub async fn enable_versioning(&mut self, bucket: &str) -> Result<(), RequestError> {
        let body = ENABLE.as_bytes();
        match self.about_versions("PUT", bucket, body, &mut ()).await? {
            200..300 => Ok(()),
            status => Err(RequestError::Http(status)),
        }
    }

    async fn about_versions(
        &mut self,
        method: &str,
        bucket: &str,
        body: &[u8],
        visit: &mut impl Visitor,
    ) -> Result<u16, RequestError> {
        // Like any request for a bucket itself.
        if !self
            .prepare_path("HEAD", bucket, &[])
            .map_err(|_| RequestError::Transport)?
        {
            return Err(RequestError::Transport);
        }
        self.acquire::<false>().await?;
        let payload = Extended {
            body,
            sha256: None,
            query: Some(Query {
                encoded: "versioning=",
                resource: ("?versioning", ""),
            }),
            headers: &[],
        };
        self.signer.headers(
            &self.credentials,
            method,
            &self.path,
            payload,
            SystemTime::now(),
            &mut self.head,
        );
        Ok(self.exchange(body, visit).await?.status)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_certain_answer_says_something_about_versions() {
        let root = |inside: &str| {
            format!(
                "<?xml version=\"1.0\"?>\n<VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">{inside}</VersioningConfiguration>\n"
            )
        };
        for (text, expected) in [
            (root("<Status>Enabled</Status>"), Versioning::Enabled),
            (root("<Status> Suspended\n</Status>"), Versioning::Suspended),
            (root("<MfaDelete>Disabled</MfaDelete>"), Versioning::Never),
            (root("<Status/>"), Versioning::Never),
            (
                root("<Own><Status>Enabled</Status></Own>"),
                Versioning::Never,
            ),
            (
                "<a:VersioningConfiguration xmlns:a='b'/>".into(),
                Versioning::Never,
            ),
            (
                root("<Status>&#69;na<![CDATA[bled]]></Status>"),
                Versioning::Enabled,
            ),
            (
                root("<Status>enabled</Status>"),
                Versioning::Other("enabled".into()),
            ),
            (
                root("<Status>Enabled</Status><Status/>"),
                Versioning::Unreadable,
            ),
            (root("<Status>Enabled<a/></Status>"), Versioning::Unreadable),
            (root("") + "<a/>", Versioning::Unreadable),
            (root("") + "a", Versioning::Unreadable),
            (root("&own;"), Versioning::Unreadable),
            ("<Error/>".into(), Versioning::Unreadable),
            ("<VersioningConfiguration>".into(), Versioning::Unreadable),
            (String::new(), Versioning::Unreadable),
        ] {
            assert_eq!(Versioning::parse(text.as_bytes()), expected, "{text}");
        }
        assert_eq!(Versioning::parse(b"\xff"), Versioning::Unreadable);
        assert_eq!(Versioning::parse(ENABLE.as_bytes()), Versioning::Enabled);
    }

    #[test]
    fn tags_are_part_of_a_document() {
        let text = |text: &str| text.to_owned();
        let tags = Tags::new(&[("a", text("1 &amp; 2")), ("b>", text("ü"))]).unwrap();
        assert!(tags.document.ends_with(
            "\t<TagSet>\n\t\t<Tag><Key>a</Key><Value>1 &amp; 2</Value></Tag>\n\t\t<Tag><Key>b></Key><Value>ü</Value></Tag>\n\t</TagSet>\n</Tagging>\n"
        ));
        assert!(Tags::new(&[]).is_ok());
        for bad in ["<", "&", "&own;", "a&b", "\0", "]]>"] {
            assert!(Tags::new(&[("a", text(bad))]).is_err(), "{bad}");
            assert!(Tags::new(&[(bad, text("a"))]).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_path_gets_the_version_of_the_answer() {
        let named = |version: &str| {
            let mut named = Named::default();
            named.header("X-Amz-Version-Id", version.as_bytes());
            named
        };
        let mut path = String::from("/b/k~old");
        named(" v.1 ").name(&mut path, 4).unwrap();
        assert_eq!(path, "/b/k~v.1");
        Named::default().name(&mut path, 4).unwrap();
        named("").name(&mut path, 4).unwrap();
        assert_eq!(path, "/b/k~v.1");
        for bad in ["a/b", "a,b", "a\tb"] {
            assert_eq!(named(bad).name(&mut path, 4), Err(RequestError::Unnamed));
        }
        assert_eq!(path, "/b/k~v.1");
    }
}
