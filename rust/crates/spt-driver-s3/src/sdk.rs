//! Steps whose requests an SDK sends, with connections, signatures and
//! repetitions of its own. What a request is about, and what its answer says,
//! are the same as for any other step.

use crate::{
    Client, Note, Object, RequestError,
    delete::Batch,
    encode, list,
    multipart::{Part, Receipt},
    options::Checksum,
    split,
    trace::Watch,
};
use spt_core::range::Span;
use spt_http::{Response, Visitor};
use std::{future::Future, pin::Pin};

/// What the lanes of a step share.
pub trait Sdk: Send + Sync {
    /// For one client, which stays on the thread that asks for it.
    fn sender(&self) -> Box<dyn Sender>;
    /// What the log of the step says before its first request.
    fn introduction(&self) -> Vec<Note>;
    /// Likewise after its last one.
    fn summary(&self) -> Vec<Note>;
    /// What the answer about a part says for the document that ends its upload.
    fn checksum(&self) -> Checksum;
}

/// Sends one request at a time.
pub trait Sender {
    /// `visit` sees only the last answer if there are several ones. What it
    /// refuses is an error, like an answer without an end.
    fn send<'a>(&'a mut self, call: Call<'a>, visit: &'a mut dyn Visitor) -> Answer<'a>;
}

pub type Answer<'a> = Pin<Box<dyn Future<Output = Result<Response, RequestError>> + 'a>>;

#[derive(Clone, Copy)]
pub struct Call<'a> {
    pub bucket: &'a str,
    /// Empty if the request is about the bucket.
    pub key: &'a str,
    pub what: What<'a>,
}

/// An empty version is the latest one. Headers have lower-case names.
#[derive(Clone, Copy)]
pub enum What<'a> {
    Put {
        body: &'a [u8],
        headers: &'a [(String, String)],
        sha256: Option<&'a [u8; 32]>,
    },
    PutPart {
        part: Part<'a>,
        body: &'a [u8],
    },
    /// Of the object at this encoded path, which can have a version.
    Copy {
        source: &'a str,
    },
    Get {
        version: &'a str,
        span: Option<Span>,
    },
    Head {
        version: &'a str,
    },
    Delete {
        version: &'a str,
    },
    DeleteBatch(&'a Batch),
    List(list::Request<'a>),
    Start {
        headers: &'a [(String, String)],
    },
    Complete {
        upload: &'a str,
        parts: &'a [&'a Receipt],
    },
    Abort {
        upload: &'a str,
    },
}

/// Append `text` as it is in the arguments of a URL.
pub fn argument(text: &str, out: &mut String) {
    encode::<false>(text, out);
}

impl<'a> What<'a> {
    /// None for a method that no object has.
    pub(super) fn of(method: &str, object: Object<'a>, body: &'a [u8]) -> Option<Self> {
        let version = object.version;
        Some(match method {
            "PUT" => match object.part {
                Some(part) => Self::PutPart { part, body },
                None => Self::Put {
                    body,
                    headers: object.headers,
                    sha256: object.sha256,
                },
            },
            "GET" => Self::Get {
                version,
                span: None,
            },
            "HEAD" => Self::Head { version },
            "DELETE" => Self::Delete { version },
            _ => return None,
        })
    }
}

impl Client {
    /// Have the SDK do this, whose path and method are good.
    pub(super) async fn delegate(
        &mut self,
        path: &str,
        what: Option<What<'_>>,
        visit: &mut dyn Visitor,
    ) -> Result<Response, RequestError> {
        let sender = self.sender.as_mut().ok_or(RequestError::Transport)?;
        let what = what.ok_or(RequestError::Transport)?;
        let (bucket, key) = split(path).map_err(|_| RequestError::Transport)?;
        let key = key.unwrap_or_default();
        let call = Call { bucket, key, what };
        let response = match &mut self.tracer {
            None => sender.send(call, visit).await?,
            Some(tracer) => {
                let mut watch = Watch::new(visit);
                tracer.start();
                let sent = sender.send(call, &mut watch).await;
                let (seen, named) = (watch.seen, watch.named);
                tracer.stop(sent.as_ref().ok(), seen);
                tracer.name(named);
                sent?
            }
        };
        self.latency_us = response.latency_us;
        self.ttfb_us = response.ttfb_us;
        Ok(response)
    }
}
