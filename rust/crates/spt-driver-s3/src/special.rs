//! Steps that work with the tags of objects, or with their versions. Few do,
//! and only they come here.

use crate::{
    Client, Object, RequestError, encode,
    list::{Body, next, reader},
    signing::{Payload, Query},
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
    /// The answers can name the versions of the objects.
    pub versions: bool,
    /// The requests are for the tags of the objects.
    pub tags: Option<Document>,
}

/// What a request puts on an object or a bucket.
pub(super) struct Document {
    text: String,
    md5: String,
}

impl Document {
    fn new(text: String) -> Self {
        let md5 = STANDARD.encode(Md5::digest(&text));
        Self { text, md5 }
    }

    /// The tags of an object. The texts are those of an XML document already, as in v5.
    pub fn tags(all: &[(&str, String)]) -> Result<Self, String> {
        let mut xml = String::from(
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
            xml.push_str(&format!(
                "\t\t<Tag><Key>{name}</Key><Value>{value}</Value></Tag>\n"
            ));
        }
        xml.push_str("\t</TagSet>\n</Tagging>\n");
        Ok(Self::new(xml))
    }
}

/// A request about an object or a bucket, with what it puts there.
#[derive(Clone, Copy)]
struct About<'a> {
    document: Option<&'a Document>,
    query: Query<'a>,
}

impl Payload for About<'_> {
    const EXTRA: bool = true;
    const WHOLE: bool = false;

    fn length(&self) -> usize {
        self.document.map_or(0, |document| document.text.len())
    }

    fn signed(&self) -> impl Display {
        match self.document {
            Some(_) => "content-md5;host;x-amz-content-sha256;x-amz-date",
            None => "host;x-amz-content-sha256;x-amz-date",
        }
    }

    fn document(&self) -> Option<&str> {
        self.document.map(|document| &*document.md5)
    }

    fn query(&self) -> Option<Query<'_>> {
        Some(self.query)
    }
}

/// The version that an answer names.
#[derive(Debug, Default)]
pub struct Named {
    version: Option<String>,
    /// It names several ones, or one that is not a text.
    unclear: bool,
}

impl Visitor for Named {
    fn header(&mut self, name: &str, raw: &[u8]) {
        if name.eq_ignore_ascii_case("x-amz-version-id") {
            match (std::str::from_utf8(raw.trim_ascii()), &self.version) {
                (Ok(version), None) => self.version = Some(version.into()),
                (Ok(version), Some(other)) if version == other => {}
                _ => self.unclear = true,
            }
        }
    }
    fn body(&mut self, _: &[u8]) {}
}

impl Named {
    /// An answer to a request about a `version` has to be about that one, and
    /// any other answer about only one.
    pub(super) fn check(&self, version: &str) -> Result<(), RequestError> {
        let named = self.version.as_deref().unwrap_or_default();
        match version {
            "" if self.unclear => Err(RequestError::Unnamed),
            "" => Ok(()),
            _ if !self.unclear && (named.is_empty() || named == version) => Ok(()),
            _ => Err(RequestError::OtherVersion),
        }
    }

    /// Likewise for what came of a request. That another version is missing or
    /// protected says nothing about this one.
    pub(super) fn judge(
        &self,
        version: &str,
        result: Result<u64, RequestError>,
    ) -> Result<u64, RequestError> {
        if let Ok(_) | Err(RequestError::Http(_)) = result {
            self.check(version)?;
        }
        result
    }

    /// It is empty if the answer names none, and None if nobody can tell.
    pub fn version(self) -> Option<String> {
        (!self.unclear).then(|| self.version.unwrap_or_default())
    }

    /// Replace `version` by this one, if there is one. An item list has to be
    /// able to have it. If the request named a version, it has to be that one.
    pub fn replace(self, version: &mut String) -> Result<(), RequestError> {
        self.check(version)?;
        let Some(named) = self.version.filter(|named| !named.is_empty()) else {
            return Ok(());
        };
        if version.is_empty() {
            if !versions::can_be_listed(&named) {
                return Err(RequestError::Unnamed);
            }
            *version = named;
        }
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
        } else if depth < 2 && !part.trim_ascii().is_empty() {
            return None;
        }
    }
}

impl Client {
    /// Whether the requests about objects need [Self::request_special].
    #[inline]
    pub fn is_special(&self) -> bool {
        self.config.special.is_some() || self.sender.is_some()
    }

    /// Like [Self::request_typed], for the tags of the object if the step is
    /// about those, and for this `version`. Afterwards it is that of the
    /// answer, if it names one.
    pub async fn request_special<const ACQUIRED: bool>(
        &mut self,
        method: &str,
        path: &str,
        version: &mut String,
        body: &[u8],
    ) -> Result<u64, RequestError> {
        let special = self.config.special.clone().unwrap_or_default();
        let mut named = Named::default();
        let result = if let Some(tags) = &special.tags {
            let tags = (method == "PUT").then_some(tags);
            let sent = self.request_tags::<ACQUIRED>(method, path, version, tags, &mut named);
            sent.await
        } else {
            let object = Object {
                version,
                ..Object::plain(path)
            };
            self.request_object::<ACQUIRED>(method, object, body, &mut named)
                .await
        };
        // Any other step takes the answers as they are.
        let result = match version.is_empty() && !self.names_versions() {
            true => result,
            false => named.judge(version, result),
        };
        let result = result.and_then(|bytes| {
            if special.versions {
                named.replace(version)?;
            }
            Ok(bytes)
        });
        self.traced(result, |bytes| *bytes)
    }

    /// Like [Self::request_typed], for this version of an object if it is not
    /// empty. This does not depend on whether the step works with versions.
    pub async fn request_version<const ACQUIRED: bool>(
        &mut self,
        method: &str,
        path: &str,
        version: &str,
        body: &[u8],
    ) -> Result<u64, RequestError> {
        let object = Object {
            version,
            ..Object::plain(path)
        };
        let mut named = Named::default();
        let result = self
            .request_object::<ACQUIRED>(method, object, body, &mut named)
            .await;
        self.traced(named.judge(version, result), |bytes| *bytes)
    }

    /// As in v5, tags do not count as bytes.
    async fn request_tags<const ACQUIRED: bool>(
        &mut self,
        method: &str,
        path: &str,
        version: &str,
        tags: Option<&Document>,
        visit: &mut impl Visitor,
    ) -> Result<u64, RequestError> {
        self.prepare_object(method, path, version, &[])?;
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
        let payload = About {
            document: tags,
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
        )?;
        let body = tags.map_or("", |tags| &tags.text).as_bytes();
        let response = self.exchange(body, visit).await?;
        Self::transferred(method, &[], response).map(|_| 0)
    }

    /// What `/bucket` says about the versions of its objects.
    pub async fn versioning(&mut self, bucket: &str) -> Result<Versioning, RequestError> {
        let mut body = Body::default();
        match self.about_versions("GET", bucket, None, &mut body).await? {
            200..300 => Ok(body
                .text()
                .map_or(Versioning::Unreadable, Versioning::parse)),
            status => Err(RequestError::Http(status)),
        }
    }

    /// Have `/bucket` keep every version of its objects from now on.
    pub async fn enable_versioning(&mut self, bucket: &str) -> Result<(), RequestError> {
        let document = Document::new(ENABLE.into());
        let document = Some(&document);
        match self
            .about_versions("PUT", bucket, document, &mut ())
            .await?
        {
            200..300 => Ok(()),
            status => Err(RequestError::Http(status)),
        }
    }

    async fn about_versions(
        &mut self,
        method: &str,
        bucket: &str,
        document: Option<&Document>,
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
        let payload = About {
            document,
            query: Query {
                encoded: "versioning=",
                resource: ("?versioning", ""),
            },
        };
        self.signer.headers(
            &self.credentials,
            method,
            &self.path,
            payload,
            SystemTime::now(),
            &mut self.head,
        )?;
        let body = document.map_or("", |document| &document.text).as_bytes();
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
            (root("Suspended"), Versioning::Unreadable),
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
        let tags = Document::tags(&[("a", text("1 &amp; 2")), ("b>", text("ü"))]).unwrap();
        assert!(tags.text.ends_with(
            "\t<TagSet>\n\t\t<Tag><Key>a</Key><Value>1 &amp; 2</Value></Tag>\n\t\t<Tag><Key>b></Key><Value>ü</Value></Tag>\n\t</TagSet>\n</Tagging>\n"
        ));
        assert!(Document::tags(&[]).is_ok());
        for bad in ["<", "&", "&own;", "a&b", "\0", "]]>"] {
            assert!(Document::tags(&[("a", text(bad))]).is_err(), "{bad}");
            assert!(Document::tags(&[(bad, text("a"))]).is_err(), "{bad}");
        }
    }

    #[test]
    fn an_answer_can_name_a_version() {
        let named = |version: &str| {
            let mut named = Named::default();
            named.header("X-Amz-Version-Id", version.as_bytes());
            named
        };
        let mut version = String::new();
        for bad in ["a/b", "a,b", "a\tb", "a~b"] {
            assert_eq!(named(bad).replace(&mut version), Err(RequestError::Unnamed));
        }
        named(" v.1 ").replace(&mut version).unwrap();
        assert_eq!(version, "v.1");
        Named::default().replace(&mut version).unwrap();
        named("").replace(&mut version).unwrap();
        named("v.1").replace(&mut version).unwrap();
        // The request named one already.
        let other = named("v.2").replace(&mut version);
        assert_eq!(other, Err(RequestError::OtherVersion));
        assert_eq!(version, "v.1");
        let mut version = String::from("a~b");
        named("a~b").replace(&mut version).unwrap();
        // Two different ones are never right.
        let mut two = named("v.1");
        two.header("x-amz-version-id", b"v.1");
        assert_eq!((two.check(""), two.check("v.1")), (Ok(()), Ok(())));
        two.header("x-amz-version-id", b"v.2");
        assert_eq!(two.check(""), Err(RequestError::Unnamed));
        assert_eq!(two.check("v.1"), Err(RequestError::OtherVersion));
        // No version is equal to one that is not a text.
        let mut other = Named::default();
        other.header("x-amz-version-id", b"\xff");
        assert_eq!(other.check(""), Err(RequestError::Unnamed));
        assert_eq!(other.check("\u{fffd}"), Err(RequestError::OtherVersion));
        named("\u{fffd}").check("\u{fffd}").unwrap();
    }

    #[test]
    fn no_status_makes_another_version_the_right_one() {
        let mut named = Named::default();
        named.header("x-amz-version-id", b"v.1");
        for result in [Ok(1), Err(RequestError::Http(404))] {
            assert_eq!(named.judge("", result), result);
            assert_eq!(named.judge("v.1", result), result);
            assert_eq!(named.judge("v.2", result), Err(RequestError::OtherVersion));
        }
        let lost = Err(RequestError::Transport);
        assert_eq!(named.judge("v.2", lost), lost);
    }
}
