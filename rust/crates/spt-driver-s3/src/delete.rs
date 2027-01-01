//! Delete several objects of one bucket with one request. The reply names
//! every object again. Only a reply with exactly the requested ones counts,
//! as `DeleteObjectsXmlHandler` and `DeleteRequestReconciler` of v5 have it.
use super::{
    Client, RequestError,
    list::{Body, next, reader},
    sdk::What,
    signing,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use md5::{Digest, Md5};
use quick_xml::{escape::resolve_predefined_entity, events::Event};
use std::{collections::HashMap, time::SystemTime};

/// The most objects that S3 deletes at once.
pub const MAX_OBJECTS: usize = 1000;

const HEAD: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
    <Delete xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">";
const TAIL: &str = "<Quiet>false</Quiet></Delete>";

/// Objects of one bucket, and the request for them.
#[derive(Default)]
pub struct Batch {
    body: String,
    /// The keys and versions, one after the other.
    names: String,
    /// Where each key and its version end in `names`.
    ends: Vec<(usize, usize)>,
}

impl Batch {
    pub fn clear(&mut self) {
        self.names.clear();
        self.ends.clear();
        self.body.clear();
        self.body.push_str(HEAD);
    }

    /// Add an object. An empty version means the latest one.
    pub fn add(&mut self, key: &str, version: &str) -> Result<(), &'static str> {
        if self.body.is_empty() {
            self.body.push_str(HEAD);
        }
        self.body.push_str("<Object><Key>");
        escape(key, &mut self.body)?;
        self.body.push_str("</Key>");
        if !version.is_empty() {
            self.body.push_str("<VersionId>");
            escape(version, &mut self.body)?;
            self.body.push_str("</VersionId>");
        }
        self.body.push_str("</Object>");
        self.names.push_str(key);
        let end = self.names.len();
        self.names.push_str(version);
        self.ends.push((end, self.names.len()));
        Ok(())
    }

    pub fn len(&self) -> usize {
        self.ends.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ends.is_empty()
    }

    /// The key and the version of one of them.
    pub fn object(&self, index: usize) -> (&str, &str) {
        let start = index.checked_sub(1).map_or(0, |i| self.ends[i].1);
        let (key, version) = self.ends[index];
        (&self.names[start..key], &self.names[key..version])
    }
}

fn escape(text: &str, out: &mut String) -> Result<(), &'static str> {
    for c in text.chars() {
        out.push_str(match c {
            '&' => "&amp;",
            '<' => "&lt;",
            '>' => "&gt;",
            '"' => "&quot;",
            '\'' => "&apos;",
            '\r' => "&#13;",
            '\t' | '\n' | ' '..='\u{fffd}' | '\u{10000}'.. => {
                out.push(c);
                continue;
            }
            _ => return Err("S3 DELETE identity contains a character forbidden by XML 1.0"),
        });
    }
    Ok(())
}

/// The reply to a batch, and what it says about each object.
#[derive(Default)]
pub struct Answer {
    body: Body,
    fields: [Option<String>; FIELDS.len()],
    refused: Vec<(usize, String)>,
}

/// What an entry can have. Only the first four matter.
const FIELDS: [&str; 6] = [
    "Key",
    "VersionId",
    "Code",
    "Message",
    "DeleteMarker",
    "DeleteMarkerVersionId",
];

/// The reply as a whole cannot be read.
pub const UNREADABLE: &str = "DELETE transport returned no reconciliation result";

/// The open element.
#[derive(Clone, Copy)]
enum Node {
    Document,
    Root,
    Entry { deleted: bool },
    Field { deleted: bool, field: usize },
}

impl Answer {
    /// Look for every object of `batch` in the reply. An error means that it
    /// says nothing certain about any of them.
    pub fn reconcile(&mut self, batch: &Batch) -> Result<(), &'static str> {
        self.refused.clear();
        let text = self.body.text().ok_or(UNREADABLE)?;
        let text = std::str::from_utf8(text).map_err(|_| UNREADABLE)?;
        let mut found = Found::new(batch);
        let mut wrong = None;
        // What cannot be read comes first, wherever that is.
        entries(text, &mut self.fields, |deleted, fields| {
            let [key, version, ..] = fields;
            let key = key.as_deref().unwrap_or_default();
            match found.claim((key, version.as_deref().unwrap_or_default())) {
                Ok(index) if !deleted => self.refused.push((index, reason(fields))),
                Ok(_) => {}
                Err(reason) => wrong = wrong.or(Some(reason)),
            }
        })
        .ok_or(UNREADABLE)?;
        if let Some(reason) = wrong {
            return Err(reason);
        }
        if found.count < batch.len() {
            return Err("DELETE response is missing requested identities");
        }
        self.refused.sort_unstable_by_key(|(index, _)| *index);
        Ok(())
    }

    /// The objects that the service did not delete, in the order of the
    /// request, with the reason that it gave.
    pub fn refused(&self) -> &[(usize, String)] {
        &self.refused
    }
}

/// The objects of a batch that a reply has named so far.
struct Found<'a> {
    batch: &'a Batch,
    named: Vec<bool>,
    count: usize,
    /// Only if the reply has another order than the request.
    places: HashMap<(&'a str, &'a str), usize>,
}

impl<'a> Found<'a> {
    fn new(batch: &'a Batch) -> Self {
        Self {
            batch,
            named: vec![false; batch.len()],
            count: 0,
            places: HashMap::new(),
        }
    }

    fn claim(&mut self, object: (&str, &str)) -> Result<usize, &'static str> {
        let next = self.count;
        let index =
            if next < self.named.len() && !self.named[next] && self.batch.object(next) == object {
                next
            } else {
                if self.places.is_empty() {
                    let objects = (0..self.batch.len()).map(|i| (self.batch.object(i), i));
                    self.places = objects.collect();
                }
                *self
                    .places
                    .get(&object)
                    .ok_or("DELETE response contains an unexpected identity")?
            };
        if std::mem::replace(&mut self.named[index], true) {
            return Err("DELETE response contains a duplicate identity");
        }
        self.count += 1;
        Ok(index)
    }
}

fn reason(fields: &[Option<String>; FIELDS.len()]) -> String {
    let [_, _, code, message, ..] = fields;
    let given = |text: &Option<String>| text.clone().filter(|s| !s.is_empty());
    match (given(code), given(message)) {
        (Some(code), Some(message)) => format!("{code}: {message}"),
        (code, message) => code.or(message).unwrap_or_default(),
    }
}

/// Visit each entry with whether it was deleted. `None` means that the text
/// is not a complete reply of the known form.
fn entries(
    text: &str,
    fields: &mut [Option<String>; FIELDS.len()],
    mut visit: impl FnMut(bool, &[Option<String>; FIELDS.len()]),
) -> Option<()> {
    let mut reader = reader(text);
    let mut node = Node::Document;
    let mut ended = false;
    let mut count = 0;
    loop {
        let part = match next(&mut reader)? {
            Event::Start(tag) => {
                let name = tag.local_name().into_inner();
                node = match node {
                    Node::Document if !ended && name == "DeleteResult" => Node::Root,
                    Node::Root if matches!(name, "Deleted" | "Error") && count < MAX_OBJECTS => {
                        count += 1;
                        *fields = Default::default();
                        Node::Entry {
                            deleted: name == "Deleted",
                        }
                    }
                    Node::Entry { deleted } => {
                        let field = FIELDS.iter().position(|known| *known == name)?;
                        // The marker is not part of what was asked for.
                        if fields[field].replace(String::new()).is_some() && field < 4 {
                            return None;
                        }
                        Node::Field { deleted, field }
                    }
                    _ => return None,
                };
                continue;
            }
            Event::End(_) => {
                node = match node {
                    Node::Field { deleted, .. } => Node::Entry { deleted },
                    Node::Entry { deleted } => {
                        fields[0].as_ref().filter(|key| !key.is_empty())?;
                        visit(deleted, fields);
                        Node::Root
                    }
                    Node::Root => {
                        ended = true;
                        Node::Document
                    }
                    Node::Document => return None,
                };
                continue;
            }
            Event::Text(text) => text.xml10_content(),
            Event::CData(text) => text.xml10_content(),
            Event::GeneralRef(name) => match name.resolve_char_ref().ok()? {
                Some(c) => c.to_string().into(),
                None => resolve_predefined_entity(&name)?.into(),
            },
            Event::Decl(_) | Event::PI(_) | Event::Comment(_) => continue,
            Event::Eof if ended => return Some(()),
            Event::Eof | Event::Empty(_) | Event::DocType(_) => return None,
        };
        match node {
            Node::Field { field, .. } => fields[field].as_mut()?.push_str(&part),
            Node::Document if !part.trim_ascii().is_empty() => return None,
            _ => {}
        }
    }
}

impl Client {
    /// Delete the objects of `batch` in `/bucket`. Without an error, `answer`
    /// has the reply of the service. `ACQUIRED` uses only the connection from
    /// before the engine's dispatch claim.
    pub async fn delete_batch<const ACQUIRED: bool>(
        &mut self,
        bucket: &str,
        batch: &mut Batch,
        answer: &mut Answer,
    ) -> Result<(), RequestError> {
        answer.body.clear();
        // Like any request for a bucket itself.
        if batch.is_empty()
            || !self
                .prepare_path("HEAD", bucket, &[])
                .map_err(|_| RequestError::Transport)?
        {
            return Err(RequestError::Transport);
        }
        if self.sender.is_some() {
            let what = Some(What::DeleteBatch(batch));
            let response = self.delegate(bucket, what, &mut answer.body).await?;
            return match response.status {
                200..300 => Ok(()),
                status => Err(RequestError::Http(status)),
            };
        }
        if !batch.body.ends_with(TAIL) {
            batch.body.push_str(TAIL);
        }
        let body = batch.body.as_bytes();
        let digest = STANDARD.encode(Md5::digest(body));
        let payload = signing::Document {
            length: body.len(),
            query: signing::Query {
                encoded: "delete=",
                resource: ("?delete", ""),
            },
            md5: &digest,
        };
        self.acquire::<ACQUIRED>().await?;
        self.signer.headers(
            &self.credentials,
            "POST",
            &self.path,
            payload,
            SystemTime::now(),
            &mut self.head,
        )?;
        match self.exchange(body, &mut answer.body).await?.status {
            200..300 => Ok(()),
            status => Err(RequestError::Http(status)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn batch(objects: &[(&str, &str)]) -> Batch {
        let mut batch = Batch::default();
        for (key, version) in objects {
            batch.add(key, version).unwrap();
        }
        batch
    }

    fn judge(batch: &Batch, text: &str) -> Result<Vec<(usize, String)>, &'static str> {
        let mut answer = Answer::default();
        spt_http::Visitor::body(&mut answer.body, text.as_bytes());
        answer.reconcile(batch).map(|()| answer.refused().to_vec())
    }

    fn result(entries: &str) -> String {
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">{entries}</DeleteResult>\n"
        )
    }

    #[test]
    fn a_request_has_every_character_that_xml_allows() {
        let mut batch = batch(&[("a&<>\"'\r\n\t/ü\u{10ffff}", "v&1"), ("b", "")]);
        assert_eq!(
            batch.body,
            format!(
                "{HEAD}<Object><Key>a&amp;&lt;&gt;&quot;&apos;&#13;\n\t/ü\u{10ffff}</Key>\
                 <VersionId>v&amp;1</VersionId></Object><Object><Key>b</Key></Object>"
            )
        );
        assert_eq!(batch.object(0), ("a&<>\"'\r\n\t/ü\u{10ffff}", "v&1"));
        assert_eq!(batch.object(1), ("b", ""));
        for key in ["\u{1}", "a\u{b}", "\u{fffe}", "\u{ffff}"] {
            assert!(batch.add(key, "").unwrap_err().contains("XML 1.0"));
        }
        batch.clear();
        batch.add("c", "").unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch.body, format!("{HEAD}<Object><Key>c</Key></Object>"));
    }

    #[test]
    fn a_reply_in_any_order_says_what_was_refused() {
        let batch = batch(&[("a", ""), ("b&c", "v1"), ("b&c", "v2"), ("d\r", "")]);
        let all = "<Deleted><Key>a</Key><DeleteMarker>true</DeleteMarker>\
            <DeleteMarkerVersionId>9</DeleteMarkerVersionId></Deleted>\
            <Deleted><Key>b&amp;c</Key><VersionId>v1</VersionId></Deleted>\
            <Deleted><VersionId>v2</VersionId><Key><![CDATA[b&c]]></Key></Deleted>\
            <Deleted><Key>d&#13;</Key><VersionId/></Deleted>";
        assert_eq!(judge(&batch, &result(all)), Ok(vec![]));
        let some = "<Error><Key>d&#xD;</Key><Code>AccessDenied</Code><Message>no</Message></Error>\
            <Deleted><Key>b&amp;c</Key><VersionId>v2</VersionId></Deleted>\
            <Error><Key>b&amp;c</Key><VersionId>v1</VersionId><Code></Code><Message>later</Message></Error>\
            <Error><Code>InternalError</Code><Key>a</Key></Error>";
        let refused = vec![
            (0, "InternalError".into()),
            (1, "later".into()),
            (3, "AccessDenied: no".into()),
        ];
        assert_eq!(judge(&batch, &result(some)), Ok(refused));
    }

    #[test]
    fn a_reply_about_other_objects_proves_nothing() {
        let batch = batch(&[("a", ""), ("b", "")]);
        let deleted = |key| format!("<Deleted><Key>{key}</Key></Deleted>");
        let (a, b, c) = (deleted("a"), deleted("b"), deleted("c"));
        for (entries, reason) in [
            (format!("{a}{c}"), "an unexpected identity"),
            (format!("{a}{b}{c}"), "an unexpected identity"),
            (format!("{a}{a}{b}"), "a duplicate identity"),
            (format!("{b}{a}{a}"), "a duplicate identity"),
            (a.clone(), "missing requested identities"),
            (String::new(), "missing requested identities"),
            (
                format!("{a}<Deleted><Key>b</Key><VersionId>1</VersionId></Deleted>"),
                "an unexpected identity",
            ),
        ] {
            let error = judge(&batch, &result(&entries)).unwrap_err();
            assert!(error.contains(reason), "{entries}: {error}");
        }
        for text in [
            String::new(),
            "\n".into(),
            "{}".into(),
            "<Error><Code>InternalError</Code></Error>".into(),
            result(&format!("{a}{b}")) + "<DeleteResult/>",
            result(&format!("{a}{b}")) + "more",
            result(&format!("{a}{b}")).replace("</DeleteResult>", ""),
            result(&format!("{a}{b}<Other/>")),
            result(&format!("{a}{b}")).replacen("<Deleted>", "<Deleted invalid>", 1),
            result(&format!("{a}{b}<Deleted/>")),
            result(&format!("{a}{b}<Deleted><Key/></Deleted>")),
            result(&format!("{a}{c}<Deleted><Size>1</Size></Deleted>")),
            result(&format!("{a}<Deleted><Key>b</Key><Key>b</Key></Deleted>")),
            result(&format!("{a}<Deleted><Key><b/>b</Key></Deleted>")),
            result(&format!("{a}<Deleted><Key>&b;</Key></Deleted>")),
            result(&a.repeat(MAX_OBJECTS + 1)),
            format!("<!DOCTYPE x>{}", result(&format!("{a}{b}"))),
            result(&format!("{a}{b}")).replace("<Key>", "<Key>]]>"),
            result(&format!("{a}{b}")).replace("<Key>", "<Key><?xml version=\"1.0\"?>"),
        ] {
            assert_eq!(judge(&batch, &text), Err(UNREADABLE), "{text}");
        }
        let mut answer = Answer::default();
        spt_http::Visitor::body(&mut answer.body, &[0xff]);
        assert_eq!(answer.reconcile(&batch), Err(UNREADABLE));
    }
}
