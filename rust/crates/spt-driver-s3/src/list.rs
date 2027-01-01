//! One page of an object listing: its request, and a strict reader of the
//! reply. A caller may delete what a listing names or trust that it names
//! everything, so a page is either complete and unambiguous or an error.
use super::{encode, signing::Query};
use quick_xml::{
    Reader, XmlVersion,
    escape::resolve_predefined_entity,
    events::{BytesStart, Event},
};
use spt_http::Visitor;
use std::fmt::Write;

/// The most keys that S3 returns at once.
pub const MAX_KEYS: u32 = 1000;
/// A page of the longest keys, all escaped, is still smaller.
const MAX_BYTES: usize = 16 << 20;

/// Where a listing continues.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub enum Position {
    #[default]
    Start,
    /// The token of the page before.
    Token(String),
    /// The last key and version of the page before.
    Marker { key: String, version: String },
}

/// A page to ask for. Names are raw UTF-8. Empty ones are left out.
#[derive(Clone, Copy, Debug)]
pub struct Request<'a> {
    pub prefix: &'a str,
    pub delimiter: &'a str,
    /// All versions and delete markers instead of the current objects.
    pub versions: bool,
    pub max_keys: u32,
    pub position: &'a Position,
}

impl Request<'_> {
    pub(super) fn query<'b>(&self, encoded: &'b mut String) -> Query<'b> {
        encoded.clear();
        let mut add = |name: &str, value: &str| {
            if !value.is_empty() {
                if !encoded.is_empty() {
                    encoded.push('&');
                }
                write!(encoded, "{name}=").unwrap();
                encode::<false>(value, encoded);
            }
        };
        let (mut token, mut marker) = ("", ("", ""));
        match self.position {
            Position::Start => {}
            Position::Token(text) => token = text,
            Position::Marker { key, version } => marker = (key, version),
        }
        let max_keys = self.max_keys.clamp(1, MAX_KEYS).to_string();
        // In alphabetical order, as they are signed.
        if self.versions {
            add("delimiter", self.delimiter);
            add("key-marker", marker.0);
            add("max-keys", &max_keys);
            add("prefix", self.prefix);
            add("version-id-marker", marker.1);
            encoded.push_str("&versions=");
        } else {
            add("continuation-token", token);
            add("delimiter", self.delimiter);
            add("list-type", "2");
            add("max-keys", &max_keys);
            add("prefix", self.prefix);
        }
        Query {
            encoded,
            resource: (if self.versions { "?versions" } else { "" }, ""),
        }
    }
}

/// An object, or one of its versions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub key: String,
    pub size: u64,
    /// Empty in a listing of current objects.
    pub version: String,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Page {
    pub entries: Vec<Entry>,
    pub delete_markers: u64,
    /// Groups of keys that a delimiter has replaced.
    pub common_prefixes: Vec<String>,
    /// Absent on the last page.
    pub next: Option<Position>,
}

/// Keeps the reply. It is only parsed as a whole.
#[derive(Default)]
pub(super) struct Body {
    text: Vec<u8>,
    too_long: bool,
}

impl Visitor for Body {
    fn header(&mut self, _: &str, _: &[u8]) {}

    fn body(&mut self, part: &[u8]) {
        self.too_long |= self.text.len() + part.len() > MAX_BYTES;
        if !self.too_long {
            self.text.extend_from_slice(part);
        }
    }
}

impl Body {
    pub fn clear(&mut self) {
        self.text.clear();
        self.too_long = false;
    }

    /// Everything, unless that is too long.
    pub fn text(&self) -> Option<&[u8]> {
        (!self.too_long).then_some(&*self.text)
    }

    pub fn page(&self, request: &Request<'_>) -> Result<Page, &'static str> {
        if self.too_long {
            return Err("it is too long");
        }
        let page = Page::parse(&self.text, request.versions, request.prefix)?;
        if request.delimiter.is_empty() && !page.common_prefixes.is_empty() {
            return Err("it has groups of keys in place of the keys");
        }
        Ok(page)
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Field {
    Key,
    Size,
    Version,
    Prefix,
    Truncated,
    Token,
    KeyMarker,
    VersionMarker,
    KeyCount,
    Requested,
    Encoding,
}
const FIELDS: usize = Field::Encoding as usize + 1;

/// An open element.
#[derive(Clone, Copy, PartialEq)]
enum Node {
    Root,
    Entry,
    DeleteMarker,
    CommonPrefixes,
    Field(Field),
    /// Something that no caller needs, such as an owner.
    Other,
}

impl Node {
    fn of(name: &str, parent: Option<Self>, versions: bool) -> Result<Self, &'static str> {
        use Field::*;
        Ok(match (parent, name) {
            (None, "ListBucketResult") if !versions => Self::Root,
            (None, "ListVersionsResult") if versions => Self::Root,
            (None, _) => return Err("it is not the requested kind of listing"),
            (Some(Self::Field(_)), _) => return Err("a value has an element inside"),
            (Some(Self::Root), "Contents") if !versions => Self::Entry,
            (Some(Self::Root), "Version") if versions => Self::Entry,
            (Some(Self::Root), "DeleteMarker") if versions => Self::DeleteMarker,
            (Some(Self::Root), "CommonPrefixes") => Self::CommonPrefixes,
            (Some(Self::Root), "IsTruncated") => Self::Field(Truncated),
            (Some(Self::Root), "NextContinuationToken") if !versions => Self::Field(Token),
            (Some(Self::Root), "NextKeyMarker") if versions => Self::Field(KeyMarker),
            (Some(Self::Root), "NextVersionIdMarker") if versions => Self::Field(VersionMarker),
            (Some(Self::Root), "KeyCount") => Self::Field(KeyCount),
            (Some(Self::Root), "EncodingType") => Self::Field(Encoding),
            (Some(Self::Root), "Prefix") => Self::Field(Requested),
            (Some(Self::Entry | Self::DeleteMarker), "Key") => Self::Field(Key),
            (Some(Self::Entry | Self::DeleteMarker), "VersionId") if versions => {
                Self::Field(Version)
            }
            (Some(Self::Entry), "Size") => Self::Field(Size),
            (Some(Self::CommonPrefixes), "Prefix") => Self::Field(Prefix),
            // Never read past a value that is not where it belongs.
            (
                _,
                "ListBucketResult"
                | "ListVersionsResult"
                | "Contents"
                | "Version"
                | "DeleteMarker"
                | "CommonPrefixes"
                | "Key"
                | "VersionId"
                | "Size"
                | "IsTruncated"
                | "NextContinuationToken"
                | "NextKeyMarker"
                | "NextVersionIdMarker"
                | "KeyCount"
                | "EncodingType",
            ) => return Err("an element is in the wrong place"),
            _ => Self::Other,
        })
    }
}

pub(super) fn reader(text: &str) -> Reader<&[u8]> {
    let mut reader = Reader::from_str(text);
    let config = reader.config_mut();
    (config.expand_empty_elements, config.check_comments) = (true, true);
    reader
}

/// Whether XML allows such a name of an element or an attribute.
fn is_name(name: &str) -> bool {
    let starts = |c: char| {
        matches!(c, ':' | '_' | 'A'..='Z' | 'a'..='z' | '\u{c0}'..='\u{d6}' | '\u{d8}'..='\u{f6}'
            | '\u{f8}'..='\u{2ff}' | '\u{370}'..='\u{37d}' | '\u{37f}'..='\u{1fff}'
            | '\u{200c}' | '\u{200d}' | '\u{2070}'..='\u{218f}' | '\u{2c00}'..='\u{2fef}'
            | '\u{3001}'..='\u{d7ff}' | '\u{f900}'..='\u{fdcf}' | '\u{fdf0}'..='\u{fffd}'
            | '\u{10000}'..='\u{effff}')
    };
    let goes_on = |c: char| {
        starts(c)
            || matches!(c, '-' | '.' | '0'..='9' | '\u{b7}' | '\u{300}'..='\u{36f}'
                | '\u{203f}' | '\u{2040}')
    };
    name.starts_with(starts) && name.chars().all(goes_on)
}

/// The next event, unless it cannot be part of a document at this place, which
/// the reader does not notice.
pub(super) fn next<'a>(reader: &mut Reader<&'a [u8]>) -> Option<Event<'a>> {
    let first = reader.buffer_position() == 0;
    let event = reader.read_event().ok()?;
    let sound = match &event {
        Event::Start(tag) => is_sound(tag),
        Event::Text(text) => !text.contains("]]>"),
        Event::Decl(declaration) => first && declaration.version().is_ok(),
        Event::PI(part) => is_name(part.target()) && !part.target().eq_ignore_ascii_case("xml"),
        _ => true,
    };
    sound.then_some(event)
}

/// Whether the tag of an element is well-formed. The reader only looks for its
/// end and its name.
fn is_sound(tag: &BytesStart<'_>) -> bool {
    const SPACE: [char; 4] = [' ', '\t', '\r', '\n'];
    let mut rest = tag.attributes_raw();
    while !rest.trim_start_matches(SPACE).is_empty() {
        let Some((name, value)) = rest.split_once('=') else {
            return false;
        };
        let value = value.trim_start_matches(SPACE);
        let Some(quote) = value.chars().next().filter(|c| matches!(c, '"' | '\'')) else {
            return false;
        };
        let Some((_, next)) = value[1..].split_once(quote) else {
            return false;
        };
        if !name.starts_with(SPACE) || !is_name(name.trim_matches(SPACE)) {
            return false;
        }
        rest = next;
    }
    // It also notices an attribute that is there twice.
    let sound = tag.attributes().all(|attribute| {
        attribute.is_ok_and(|attribute| {
            let value = attribute.normalized_value(XmlVersion::Implicit1_0);
            !attribute.value.contains('<') && value.is_ok()
        })
    });
    sound && is_name(tag.name().into_inner())
}

impl Page {
    /// Every key has to start with `prefix`.
    fn parse(text: &[u8], versions: bool, prefix: &str) -> Result<Self, &'static str> {
        const FORM: &str = "it is not well-formed XML";
        let text = std::str::from_utf8(text).map_err(|_| "it is not UTF-8")?;
        let mut reader = reader(text);
        let mut page = Self::default();
        let mut values: [Option<String>; FIELDS] = Default::default();
        let mut open: Vec<Node> = Vec::new();
        let mut ended = false;
        let mut value = String::new();
        loop {
            let part = match next(&mut reader).ok_or(FORM)? {
                Event::Start(tag) => {
                    if ended {
                        return Err(FORM);
                    }
                    let name = tag.local_name().into_inner();
                    open.push(Node::of(name, open.last().copied(), versions)?);
                    value.clear();
                    continue;
                }
                Event::End(_) => {
                    match open.pop().ok_or(FORM)? {
                        Node::Field(field) => {
                            let slot = &mut values[field as usize];
                            if slot.replace(std::mem::take(&mut value)).is_some() {
                                return Err("it repeats a value");
                            }
                        }
                        Node::Other => {}
                        Node::Root => ended = true,
                        node => page.add(node, &mut values, versions, prefix)?,
                    }
                    continue;
                }
                Event::Text(text) => text.xml10_content(),
                Event::CData(text) => text.xml10_content(),
                Event::GeneralRef(name) => match name.resolve_char_ref().map_err(|_| FORM)? {
                    Some(c) => c.to_string().into(),
                    None => resolve_predefined_entity(&name).ok_or(FORM)?.into(),
                },
                Event::Decl(_) | Event::PI(_) | Event::Comment(_) => continue,
                Event::Eof if ended => break,
                Event::Eof | Event::Empty(_) | Event::DocType(_) => return Err(FORM),
            };
            match open.last() {
                Some(Node::Field(_)) => value.push_str(&part),
                Some(_) => {}
                None if part.trim_ascii().is_empty() => {}
                None => return Err(FORM),
            }
        }
        page.next = position(&mut values, versions)?;
        if let Some(Position::Marker { key, .. }) = &page.next
            && !key.starts_with(prefix)
        {
            return Err("its next page starts outside the prefix");
        }
        if values[Field::Encoding as usize]
            .take()
            .is_some_and(|s| !s.trim_ascii().is_empty())
        {
            return Err("its keys are encoded, which SPT has not asked for");
        }
        // A service may leave this out, but not name another one.
        if values[Field::Requested as usize]
            .take()
            .is_some_and(|s| !s.is_empty() && s != prefix)
        {
            return Err("it is a listing of another prefix");
        }
        // Some services leave the groups out of this count.
        let named = page.entries.len() + page.common_prefixes.len();
        let count = values[Field::KeyCount as usize].take();
        if let Some(count) = count.as_deref().map(str::trim_ascii)
            && !count.is_empty()
            && count.parse::<u64>().map_err(|_| "it has no valid count")?
                > named as u64 + page.delete_markers
        {
            return Err("it has fewer keys than it says");
        }
        Ok(page)
    }

    fn add(
        &mut self,
        node: Node,
        values: &mut [Option<String>; FIELDS],
        versions: bool,
        prefix: &str,
    ) -> Result<(), &'static str> {
        let mut take = |field: Field| values[field as usize].take().filter(|s| !s.is_empty());
        if node == Node::CommonPrefixes {
            self.common_prefixes
                .push(take(Field::Prefix).ok_or("a common prefix is empty")?);
            return Ok(());
        }
        let key = take(Field::Key).ok_or("an entry has no key")?;
        if !key.starts_with(prefix) {
            return Err("it has a key outside the prefix");
        }
        let version = take(Field::Version);
        if versions && version.is_none() {
            return Err("an entry has no version");
        }
        if node == Node::DeleteMarker {
            self.delete_markers += 1;
            return Ok(());
        }
        let size = take(Field::Size)
            .and_then(|n| n.trim_ascii().parse::<i64>().ok())
            .and_then(|n| u64::try_from(n).ok())
            .ok_or("an entry has no valid size")?;
        self.entries.push(Entry {
            key,
            size,
            version: version.unwrap_or_default(),
        });
        Ok(())
    }
}

fn position(
    values: &mut [Option<String>; FIELDS],
    versions: bool,
) -> Result<Option<Position>, &'static str> {
    let mut take = |field: Field| values[field as usize].take().filter(|s| !s.is_empty());
    match take(Field::Truncated).as_deref().map(str::trim_ascii) {
        Some("false") => return Ok(None),
        Some("true") => {}
        _ => return Err("it does not say whether it is complete"),
    }
    let next = if versions {
        take(Field::KeyMarker)
            .zip(take(Field::VersionMarker))
            .map(|(key, version)| Position::Marker { key, version })
    } else {
        take(Field::Token).map(Position::Token)
    };
    next.ok_or("it does not say where the next page starts")
        .map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn current(body: &str) -> Result<Page, &'static str> {
        let text = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">{body}</ListBucketResult>\n"
        );
        Page::parse(text.as_bytes(), false, "")
    }

    fn versions(body: &str) -> Result<Page, &'static str> {
        let text = format!("<ListVersionsResult>{body}</ListVersionsResult>");
        Page::parse(text.as_bytes(), true, "")
    }

    const END: &str = "<IsTruncated>false</IsTruncated>";
    const MORE: &str = "<IsTruncated>true</IsTruncated>";

    fn entry(key: &str, size: u64, version: &str) -> Entry {
        Entry {
            key: key.into(),
            size,
            version: version.into(),
        }
    }

    #[test]
    fn a_query_has_encoded_parameters_in_order() {
        let mut out = String::new();
        let mut query = |versions, position: &Position| {
            let request = Request {
                prefix: "a b/ü&",
                delimiter: "/",
                versions,
                max_keys: 0,
                position,
            };
            let query = request.query(&mut out);
            assert_eq!(query.resource.0, if versions { "?versions" } else { "" });
            query.encoded.to_owned()
        };
        let prefix = "prefix=a%20b%2F%C3%BC%26";
        assert_eq!(
            query(false, &Position::Start),
            format!("delimiter=%2F&list-type=2&max-keys=1&{prefix}")
        );
        assert_eq!(
            query(false, &Position::Token("1+/=".into())),
            format!("continuation-token=1%2B%2F%3D&delimiter=%2F&list-type=2&max-keys=1&{prefix}")
        );
        let marker = Position::Marker {
            key: "k=".into(),
            version: "v+".into(),
        };
        assert_eq!(
            query(true, &marker),
            format!(
                "delimiter=%2F&key-marker=k%3D&max-keys=1&{prefix}&version-id-marker=v%2B&versions="
            )
        );
        assert_eq!(
            query(true, &Position::Start),
            format!("delimiter=%2F&max-keys=1&{prefix}&versions=")
        );
    }

    #[test]
    fn current_objects_are_read_with_every_character() {
        let page = current(&format!(
            "<Name>b</Name><Prefix></Prefix><KeyCount>3</KeyCount>{MORE}\
             <Contents><Key>a &amp; &lt;b&gt;&#13;&#x20AC; </Key><Size> 7\n</Size>\
             <Owner><ID>x</ID></Owner><ETag>&quot;0&quot;</ETag></Contents>\n\
             <Contents><Size>0</Size><Key><![CDATA[<raw>&amp;]]>tail</Key></Contents>\
             <CommonPrefixes><Prefix>a/b/</Prefix></CommonPrefixes>\
             <NextContinuationToken>t&#61;</NextContinuationToken><!-- end -->"
        ))
        .unwrap();
        assert_eq!(
            page,
            Page {
                entries: vec![
                    entry("a & <b>\r\u{20ac} ", 7, ""),
                    entry("<raw>&amp;tail", 0, "")
                ],
                delete_markers: 0,
                common_prefixes: vec!["a/b/".into()],
                next: Some(Position::Token("t=".into())),
            }
        );
        let empty = current(&format!("<Prefix/>{END}<NextContinuationToken/>")).unwrap();
        assert_eq!(empty, Page::default());
    }

    #[test]
    fn versions_and_delete_markers_are_told_apart() {
        let page = versions(&format!(
            "{MORE}<Version><Key>k</Key><VersionId>null</VersionId><Size>9</Size></Version>\
             <DeleteMarker><Key>k</Key><VersionId>2</VersionId></DeleteMarker>\
             <Version><Key>k</Key><VersionId>1</VersionId><Size>8</Size></Version>\
             <NextKeyMarker>k</NextKeyMarker><NextVersionIdMarker>1</NextVersionIdMarker>"
        ))
        .unwrap();
        assert_eq!(page.entries, [entry("k", 9, "null"), entry("k", 8, "1")]);
        assert_eq!(page.delete_markers, 1);
        let next = Position::Marker {
            key: "k".into(),
            version: "1".into(),
        };
        assert_eq!(page.next, Some(next));
    }

    #[test]
    fn an_incomplete_or_ambiguous_page_is_refused() {
        const OBJECT: &str = "<Contents><Key>k</Key><Size>1</Size></Contents>";
        assert_eq!(current(&format!("{END}{OBJECT}")).unwrap().entries.len(), 1);
        for body in [
            String::new(),
            OBJECT.into(),
            format!("{END}{END}"),
            format!("{MORE}{OBJECT}"),
            format!("{MORE}<NextContinuationToken></NextContinuationToken>"),
            format!("{MORE}<NextKeyMarker>k</NextKeyMarker>"),
            "<IsTruncated>False</IsTruncated>".into(),
            "<IsTruncated></IsTruncated>".into(),
            "<IsTruncated><b>false</b></IsTruncated>".into(),
            format!("{END}<Contents><Key>k</Key></Contents>"),
            format!("{END}<Contents><Size>1</Size></Contents>"),
            format!("{END}<Contents><Key/><Size>1</Size></Contents>"),
            format!("{END}<Contents><Key>k</Key><Size>-1</Size></Contents>"),
            format!("{END}<Contents><Key>k</Key><Size>1.5</Size></Contents>"),
            format!("{END}<Contents><Key>k</Key><Size>9223372036854775808</Size></Contents>"),
            format!("{END}<Contents><Key>k</Key><Key>l</Key><Size>1</Size></Contents>"),
            format!("{END}<Contents><Key>k</Key><Size>1</Size><Size>1</Size></Contents>"),
            format!("{END}<Contents><Owner><Key>k</Key></Owner><Size>1</Size></Contents>"),
            format!("{END}<Contents><Key>k</Key><Size>1</Size><VersionId>1</VersionId></Contents>"),
            format!("{END}<Contents>{OBJECT}</Contents>"),
            format!("{END}<Group>{OBJECT}</Group>"),
            format!("{END}<Key>k</Key>"),
            format!("{END}<Version><Key>k</Key><Size>1</Size></Version>"),
            format!("{END}<DeleteMarker><Key>k</Key></DeleteMarker>"),
            format!("{END}<CommonPrefixes></CommonPrefixes>"),
            format!("{END}<Contents><Key>&unknown;</Key><Size>1</Size></Contents>"),
            format!("{END}<Contents><Key>k</Size></Contents>"),
            format!("{END}<ListBucketResult></ListBucketResult>"),
            format!("{END}</ListBucketResult><ListBucketResult>{END}"),
            format!("{END}</ListBucketResult>text<ListBucketResult>"),
        ] {
            assert!(current(&body).is_err(), "{body}");
        }
        let version = |inner: &str| format!("{END}<Version><Key>k</Key>{inner}</Version>");
        assert!(versions(&version("<Size>1</Size><VersionId>1</VersionId>")).is_ok());
        for body in [
            version("<Size>1</Size>"),
            version("<Size>1</Size><VersionId></VersionId>"),
            version("<VersionId>1</VersionId>"),
            format!("{END}{OBJECT}"),
            format!("{END}<DeleteMarker><Key>k</Key></DeleteMarker>"),
            format!(
                "{END}<DeleteMarker><Key>k</Key><VersionId>1</VersionId><Size>0</Size></DeleteMarker>"
            ),
            format!("{MORE}<NextKeyMarker>k</NextKeyMarker>"),
            format!("{MORE}<NextVersionIdMarker>1</NextVersionIdMarker>"),
            format!("{MORE}<NextContinuationToken>t</NextContinuationToken>"),
        ] {
            assert!(versions(&body).is_err(), "{body}");
        }
    }

    #[test]
    fn only_a_whole_document_of_the_right_kind_counts() {
        let good = "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>";
        assert!(Page::parse(good.as_bytes(), false, "").is_ok());
        assert!(Page::parse(good.as_bytes(), true, "").is_err());
        for end in 0..good.len() {
            assert!(
                Page::parse(&good.as_bytes()[..end], false, "").is_err(),
                "{end}"
            );
        }
        for attributes in [
            "a='1' b=\"&lt;&#50;\"",
            "xmlns='x' xmlns:y='z'",
            "é.-1\t=\n'=\"'  _ = '' ",
        ] {
            let text = good.replace("<IsTruncated>", &format!("<IsTruncated {attributes}>"));
            assert!(Page::parse(text.as_bytes(), false, "").is_ok(), "{text}");
        }
        for other in ["<O a='1'/>", "<O a='1' ></O >", "<!-- - a='1' -->"] {
            let text = good.replace("</L", &format!("{other}</L"));
            assert!(Page::parse(text.as_bytes(), false, "").is_ok(), "{text}");
        }
        for other in [
            "<1/>",
            "<O,/>",
            "<Oa='1'/>",
            "<O a='1'b='2'/>",
            "<!-- -- -->",
        ] {
            let text = good.replace("</L", &format!("{other}</L"));
            assert!(Page::parse(text.as_bytes(), false, "").is_err(), "{text}");
        }
        for attributes in [
            "a",
            "a=",
            "a=1",
            "a='1",
            "a='<'",
            "a='&b;'",
            "a='&'",
            "a='1' a='2'",
            "a='1'b='2'",
            "1a='1'",
            "a b='1'",
            "='1'",
            "a='1' b",
        ] {
            let text = good.replace("<IsTruncated>", &format!("<IsTruncated {attributes}>"));
            assert!(Page::parse(text.as_bytes(), false, "").is_err(), "{text}");
        }
        for text in [
            "<Error><Code>AccessDenied</Code></Error>",
            "<html></html>",
            "<!DOCTYPE x [<!ENTITY e \"k\">]><ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>",
        ] {
            assert!(Page::parse(text.as_bytes(), false, "").is_err(), "{text}");
        }
        assert!(Page::parse(b"<ListBucketResult>\xff</ListBucketResult>", false, "").is_err());
        let mut request = Request {
            prefix: "",
            delimiter: "/",
            versions: false,
            max_keys: 1,
            position: &Position::Start,
        };
        let mut body = Body::default();
        body.body(good.as_bytes());
        assert!(body.page(&request).is_ok());
        body.body(&vec![b' '; MAX_BYTES]);
        assert_eq!(body.page(&request), Err("it is too long"));
        // Only a delimiter may replace keys.
        let group = "<CommonPrefixes><Prefix>a/</Prefix></CommonPrefixes></ListBucketResult>";
        let mut body = Body::default();
        body.body(good.replace("</ListBucketResult>", group).as_bytes());
        assert_eq!(body.page(&request).unwrap().common_prefixes, ["a/"]);
        request.delimiter = "";
        assert!(body.page(&request).is_err());
    }

    #[test]
    fn a_page_answers_its_request_and_its_own_count() {
        let object = |key| format!("<Contents><Key>{key}</Key><Size>1</Size></Contents>");
        let parse = |body: &str, versions, prefix| {
            let root = if versions {
                "ListVersionsResult"
            } else {
                "ListBucketResult"
            };
            let text = format!("<{root}>{END}{body}</{root}>");
            Page::parse(text.as_bytes(), versions, prefix).map(|page| page.entries.len())
        };
        let two = object("a/1") + &object("a/2");
        assert_eq!(parse(&two, false, "a/"), Ok(2));
        assert!(parse(&two, false, "a/1").is_err());
        let marker = "<DeleteMarker><Key>b</Key><VersionId>1</VersionId></DeleteMarker>";
        assert_eq!(parse(marker, true, ""), Ok(0));
        assert!(parse(marker, true, "a").is_err());
        let next = |key: &str| {
            let body = format!(
                "{MORE}<NextKeyMarker>{key}</NextKeyMarker><NextVersionIdMarker>1</NextVersionIdMarker>"
            );
            let text = format!("<ListVersionsResult>{body}</ListVersionsResult>");
            Page::parse(text.as_bytes(), true, "a/").is_ok()
        };
        assert!(next("a/1") && !next("z"));
        for (count, right) in [
            (" 2\n", true),
            ("1", true),
            ("", true),
            ("3", false),
            ("x", false),
            ("99999999999999999999999", false),
        ] {
            let body = format!("{two}<KeyCount>{count}</KeyCount>");
            assert_eq!(parse(&body, false, "").is_ok(), right, "{count}");
        }
        assert!(parse(&format!("{marker}<KeyCount>1</KeyCount>"), true, "").is_ok());
        for (echo, right) in [("a/", true), ("", true), ("a", false), ("a/1", false)] {
            let body = format!("<Prefix>{echo}</Prefix>{two}");
            assert_eq!(parse(&body, false, "a/").is_ok(), right, "{echo}");
        }
        assert!(parse("<EncodingType/>", false, "").is_ok());
        assert!(parse("<EncodingType> </EncodingType>", false, "").is_ok());
        assert!(parse("<EncodingType>url</EncodingType>", false, "").is_err());
    }

    #[test]
    fn a_namespace_prefix_hides_nothing() {
        let text = "<s:ListBucketResult xmlns:s=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                    <s:IsTruncated>false</s:IsTruncated><s:Contents><s:Key>k</s:Key>\
                    <s:Size>1</s:Size></s:Contents></s:ListBucketResult>";
        let page = Page::parse(text.as_bytes(), false, "").unwrap();
        assert_eq!(page.entries, [entry("k", 1, "")]);
    }
}
