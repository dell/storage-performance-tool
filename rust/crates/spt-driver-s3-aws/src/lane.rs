//! One lane of a step, with the client of its thread.
use crate::{Shared, settings::MOST_PARTS, watch::Exchange};
use aws_sdk_s3::{
    Client,
    error::SdkError,
    operation::upload_part::UploadPartOutput,
    primitives::ByteStream,
    types::{ChecksumAlgorithm, CompletedMultipartUpload, CompletedPart, Delete, ObjectIdentifier},
};
use aws_smithy_runtime_api::http::Headers;
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use spt_core::range::Span;
use spt_driver_s3::{
    Checksum, RequestError,
    delete::Batch,
    list::{self, Position},
    multipart::{Part, Receipt},
    sdk::{Answer, Call, Sender, What},
};
use spt_http::{Response, Visitor};
use std::{
    error::Error,
    sync::{Arc, OnceLock, atomic::Ordering::Relaxed},
    time::Duration,
};
use tokio::time::Instant;

/// How many parts of one object are under way at once.
const PARTS_AT_ONCE: usize = 8;
/// How long the end of a step works on uploads that it has to end.
const CLEANUP: Duration = Duration::from_secs(10);
/// How many of them at once.
const ENDS_AT_ONCE: usize = 32;

/// Send a request of the SDK that `exchange` watches, with these headers.
macro_rules! ask {
    ($request:expr, $exchange:expr, $headers:expr) => {{
        let (exchange, headers) = ($exchange.clone(), $headers.to_vec());
        let request = $request.customize().mutate_request(move |request| {
            // Each attempt has a request of its own.
            request.add_extension(exchange.clone());
            for (name, value) in &headers {
                request.headers_mut().insert(name.clone(), value.clone());
            }
        });
        request.send().await.map_err(erase)
    }};
}

const NO_HEADERS: [(String, String); 0] = [];

pub struct Lane {
    shared: Arc<Shared>,
    client: Client,
    /// The number of its endpoint.
    site: usize,
}

impl Lane {
    pub fn new(shared: Arc<Shared>, client: Client, site: usize) -> Self {
        Self {
            shared,
            client,
            site,
        }
    }
}

impl Sender for Lane {
    fn send<'a>(&'a mut self, call: Call<'a>, visit: &'a mut dyn Visitor) -> Answer<'a> {
        Box::pin(async move {
            let exchange = Exchange::new(!matches!(call.what, What::Get { .. }));
            let work = self.request(call, &exchange, visit);
            let Some(most) = self.shared.settings.request else {
                return work.await;
            };
            let answer = tokio::time::timeout(most, work).await;
            answer.unwrap_or_else(|_| {
                self.shared.late.fetch_add(1, Relaxed);
                Err(exchange.state().silence())
            })
        })
    }
}

fn some(text: &str) -> Option<String> {
    (!text.is_empty()).then(|| text.to_owned())
}

fn stream(bytes: &[u8]) -> ByteStream {
    Bytes::copy_from_slice(bytes).into()
}

fn algorithm(checksum: Checksum) -> ChecksumAlgorithm {
    match checksum {
        Checksum::Md5 => ChecksumAlgorithm::Md5,
        Checksum::Crc32 => ChecksumAlgorithm::Crc32,
        Checksum::Crc32c => ChecksumAlgorithm::Crc32C,
        Checksum::Crc64Nvme => ChecksumAlgorithm::Crc64Nvme,
        Checksum::Sha1 => ChecksumAlgorithm::Sha1,
        Checksum::Sha256 => ChecksumAlgorithm::Sha256,
    }
}

/// The reason at the end of the chain says the most.
fn reasons(error: &dyn Error) -> String {
    let mut text = error.to_string();
    let mut next = error.source();
    while let Some(error) = next {
        let more = error.to_string();
        if !text.ends_with(&more) {
            text.push_str(": ");
            text.push_str(&more);
        }
        next = error.source();
    }
    text
}

fn show(status: u16, headers: &Headers, visit: &mut dyn Visitor) -> Result<(), RequestError> {
    visit.status(status);
    for (name, value) in headers.iter_bytes() {
        visit.header(name, value);
    }
    if visit.refuses() {
        return Err(RequestError::Transport);
    }
    Ok(())
}

impl Lane {
    async fn request(
        &self,
        Call { bucket, key, what }: Call<'_>,
        exchange: &Arc<Exchange>,
        visit: &mut dyn Visitor,
    ) -> Result<Response, RequestError> {
        let client = &self.client;
        let result = match what {
            What::Get { version, span } => {
                return self
                    .get((bucket, key, version), span, exchange, visit)
                    .await;
            }
            What::Put {
                body,
                headers,
                sha256,
            } => {
                if body.len() as u64 > self.shared.settings.part_size {
                    let object = (bucket, key);
                    return self.put_parts(object, body, headers, exchange, visit).await;
                }
                let kind = self.shared.settings.checksum;
                let whole = sha256.filter(|_| kind == Some(Checksum::Sha256));
                let request = client
                    .put_object()
                    .bucket(bucket)
                    .key(key)
                    .body(stream(body))
                    .set_tagging(self.shared.settings.tags.clone());
                let request = match whole {
                    Some(sum) => request.checksum_sha256(aws_smithy_types::base64::encode(sum)),
                    None => request.set_checksum_algorithm(kind.map(algorithm)),
                };
                ask!(request, exchange, headers).map(drop)
            }
            What::PutPart { part, body } => {
                let sent = self.put_part(bucket, key, part, body, exchange).await;
                sent.map(drop)
            }
            What::Copy { source } => {
                let request = client.copy_object().bucket(bucket).key(key);
                ask!(request.copy_source(source), exchange, NO_HEADERS).map(drop)
            }
            What::Head { version } => {
                let request = client.head_object().bucket(bucket).key(key);
                let request = request.set_version_id(some(version));
                ask!(request, exchange, NO_HEADERS).map(drop)
            }
            What::Delete { version } => {
                let request = client.delete_object().bucket(bucket).key(key);
                let request = request.set_version_id(some(version));
                ask!(request, exchange, NO_HEADERS).map(drop)
            }
            What::DeleteBatch(batch) => {
                let delete = batch_of(batch).ok_or(RequestError::Transport)?;
                let request = client.delete_objects().bucket(bucket).delete(delete);
                ask!(request, exchange, NO_HEADERS).map(drop)
            }
            What::List(request) => self.list(bucket, request, exchange).await,
            What::Start { headers } => {
                let _start = Start {
                    lane: self,
                    exchange,
                    known: true,
                };
                (self.start(bucket, key, headers, exchange).await).map(drop)
            }
            What::Complete { upload, parts } => {
                let kind = self.kind();
                let parts = parts.iter().zip(1..).map(|(receipt, number)| {
                    let receipt: &Receipt = receipt;
                    completed(number, receipt.etag(), kind, receipt.checksum())
                });
                self.complete(bucket, key, upload, parts.collect(), exchange)
                    .await
            }
            What::Abort { upload } => {
                let request = client.abort_multipart_upload().bucket(bucket).key(key);
                ask!(request.upload_id(upload), exchange, NO_HEADERS).map(drop)
            }
        };
        self.answer(exchange, result, visit)
    }

    /// What the parts of an upload have.
    fn kind(&self) -> Checksum {
        self.shared.settings.checksum.unwrap_or(Checksum::Crc32)
    }

    /// Show the last answer, also one that the SDK takes for an error. Who
    /// asks knows better what it can be.
    fn answer(
        &self,
        exchange: &Exchange,
        result: Result<(), Failed>,
        visit: &mut dyn Visitor,
    ) -> Result<Response, RequestError> {
        let state = exchange.state();
        if state.status == 0 {
            self.shared.lose(&result.err());
            return Err(state.silence());
        }
        show(state.status, &state.headers, visit)?;
        if !state.body.is_empty() {
            visit.body(&state.body);
            if visit.refuses() {
                return Err(RequestError::Transport);
            }
        }
        // What has arrived counts, and a refusal does not need its end.
        if !state.whole && (200..300).contains(&state.status) {
            self.shared.lose(&result.err());
            return Err(RequestError::Transport);
        }
        Ok(state.response(state.body.len() as u64))
    }

    async fn get(
        &self,
        (bucket, key, version): (&str, &str, &str),
        span: Option<Span>,
        exchange: &Arc<Exchange>,
        visit: &mut dyn Visitor,
    ) -> Result<Response, RequestError> {
        let range = span.map(|span| format!("bytes={}-{}", span.first(), span.last()));
        let request = self.client.get_object().bucket(bucket).key(key);
        let request = request.set_version_id(some(version)).set_range(range);
        let mut body = match ask!(request, exchange, NO_HEADERS) {
            Ok(answer) => answer.body,
            Err(error) => return self.answer(exchange, Err(error), visit),
        };
        let status = {
            let state = exchange.state();
            show(state.status, &state.headers, visit)?;
            state.status
        };
        let mut bytes = 0;
        while let Some(part) = body.next().await {
            let part = part.map_err(|error| {
                let error = Failed(reasons(&error));
                // That comes after all of the content.
                if error.0.contains("checksum mismatch") {
                    // Which is not the object if nobody asked for a part of it.
                    if span.is_none() && status != 200 {
                        return RequestError::Http(status);
                    }
                    self.shared.corrupt.fetch_add(1, Relaxed);
                    return RequestError::Checksum;
                }
                self.shared.lose(&Some(error));
                RequestError::Transport
            })?;
            bytes += part.len() as u64;
            visit.body(&part);
            if visit.refuses() {
                return Err(RequestError::Transport);
            }
        }
        Ok(exchange.state().response(bytes))
    }

    async fn list(
        &self,
        bucket: &str,
        request: list::Request<'_>,
        exchange: &Arc<Exchange>,
    ) -> Result<(), Failed> {
        let most = request.max_keys.clamp(1, list::MAX_KEYS) as i32;
        let (prefix, delimiter) = (some(request.prefix), some(request.delimiter));
        let (token, key, version) = match request.position {
            Position::Start => (None, None, None),
            Position::Token(token) => (some(token), None, None),
            Position::Marker { key, version } => (None, some(key), some(version)),
        };
        if request.versions {
            let request = self.client.list_object_versions().bucket(bucket);
            let request = request
                .set_prefix(prefix)
                .set_delimiter(delimiter)
                .max_keys(most)
                .set_key_marker(key)
                .set_version_id_marker(version);
            return ask!(request, exchange, NO_HEADERS).map(drop);
        }
        let request = self.client.list_objects_v2().bucket(bucket);
        let request = request
            .set_prefix(prefix)
            .set_delimiter(delimiter)
            .max_keys(most)
            .set_continuation_token(token);
        ask!(request, exchange, NO_HEADERS).map(drop)
    }

    /// The ID of the upload.
    async fn start(
        &self,
        bucket: &str,
        key: &str,
        headers: &[(String, String)],
        exchange: &Arc<Exchange>,
    ) -> Result<Option<String>, Failed> {
        let settings = &self.shared.settings;
        let request = self.client.create_multipart_upload();
        let request = request
            .bucket(bucket)
            .key(key)
            .set_tagging(settings.tags.clone())
            .checksum_algorithm(algorithm(self.kind()));
        let started = ask!(request, exchange, headers);
        started.map(|answer| answer.upload_id)
    }

    async fn put_part(
        &self,
        bucket: &str,
        key: &str,
        part: Part<'_>,
        body: &[u8],
        exchange: &Arc<Exchange>,
    ) -> Result<UploadPartOutput, Failed> {
        let request = self.client.upload_part();
        let request = request
            .bucket(bucket)
            .key(key)
            .upload_id(part.upload)
            .part_number(part.number as i32)
            .checksum_algorithm(algorithm(self.kind()))
            .body(stream(body));
        ask!(request, exchange, NO_HEADERS)
    }

    async fn complete(
        &self,
        bucket: &str,
        key: &str,
        upload: &str,
        parts: Vec<CompletedPart>,
        exchange: &Arc<Exchange>,
    ) -> Result<(), Failed> {
        let parts = CompletedMultipartUpload::builder().set_parts(Some(parts));
        let request = self.client.complete_multipart_upload();
        let request = request
            .bucket(bucket)
            .key(key)
            .upload_id(upload)
            .multipart_upload(parts.build());
        ask!(request, exchange, NO_HEADERS).map(drop)
    }

    /// Write an object in parts, as the client of v5 does with long ones.
    async fn put_parts(
        &self,
        (bucket, key): (&str, &str),
        body: &[u8],
        headers: &[(String, String)],
        exchange: &Arc<Exchange>,
        visit: &mut dyn Visitor,
    ) -> Result<Response, RequestError> {
        let begun = Instant::now();
        let mut start = Start {
            lane: self,
            exchange,
            known: false,
        };
        let id = match self.start(bucket, key, headers, exchange).await {
            Ok(Some(id)) if !id.trim().is_empty() => id,
            Ok(_) => return Err(RequestError::NoUpload),
            Err(error) => return self.failed(exchange, error, visit),
        };
        start.known = true;
        let mut upload = Upload {
            shared: self.shared.clone(),
            client: self.client.clone(),
            site: self.site,
            names: Some([bucket.into(), key.into(), id]),
        };
        let result = self.fill(&upload, body, begun, visit).await;
        if result.is_ok() {
            upload.names = None;
        } else {
            upload.abort().await;
        }
        result
    }

    /// What the answer of a request within an upload says about the object.
    fn failed(
        &self,
        exchange: &Exchange,
        error: Failed,
        visit: &mut dyn Visitor,
    ) -> Result<Response, RequestError> {
        let answer = self.answer(exchange, Err(error), visit)?;
        // The status alone would make a success of it.
        match answer.status {
            200..300 => Err(RequestError::Refused { passes: false }),
            status => Err(RequestError::Http(status)),
        }
    }

    /// The object has `begun` at this time.
    async fn fill(
        &self,
        upload: &Upload,
        body: &[u8],
        begun: Instant,
        visit: &mut dyn Visitor,
    ) -> Result<Response, RequestError> {
        let Some([bucket, key, id]) = &upload.names else {
            return Err(RequestError::Transport);
        };
        let kind = self.kind();
        let size = (self.shared.settings.part_size as usize).max(body.len().div_ceil(MOST_PARTS));
        let first = OnceLock::new();
        let failure = &first;
        let parts = body
            .chunks(size)
            .zip(1..)
            .map(|(piece, number)| async move {
                if failure.get().is_some() {
                    return None;
                }
                let exchange = Exchange::new(true);
                let part = Part { number, upload: id };
                match self.put_part(bucket, key, part, piece, &exchange).await {
                    Ok(answer) => {
                        let sum = checksum(&answer, kind);
                        let etag = answer.e_tag.as_deref().unwrap_or_default();
                        Some(completed(number, etag, kind, sum))
                    }
                    Err(error) => {
                        let _ = failure.set((exchange, error));
                        None
                    }
                }
            });
        // A part that arrives after the abort could stay at the target, so all
        // that are on their way have to end first.
        let parts = stream::iter(parts).buffer_unordered(PARTS_AT_ONCE);
        let mut parts: Vec<_> = parts.filter_map(std::future::ready).collect().await;
        if let Some((exchange, error)) = first.into_inner() {
            return self.failed(&exchange, error, visit);
        }
        parts.sort_by_key(|part: &CompletedPart| part.part_number);
        let exchange = Exchange::new(true);
        // The first byte of its answer is that of the object.
        exchange.state().begun = Some(begun);
        match self.complete(bucket, key, id, parts, &exchange).await {
            Ok(()) => self.answer(&exchange, Ok(()), visit),
            Err(error) => self.failed(&exchange, error, visit),
        }
    }
}

/// Why the SDK has no answer, without the type of the request.
pub struct Failed(String);

impl Shared {
    /// A request has no answer, or not all of it.
    fn lose(&self, error: &Option<Failed>) {
        self.lost.fetch_add(1, Relaxed);
        self.reason.get_or_init(|| match error {
            Some(Failed(reason)) => reason.clone(),
            None => "the answer has no end".into(),
        });
    }
}

fn erase<E: Error + Send + Sync + 'static, R: std::fmt::Debug + Send + Sync + 'static>(
    error: SdkError<E, R>,
) -> Failed {
    Failed(reasons(&error))
}

fn batch_of(batch: &Batch) -> Option<Delete> {
    let mut delete = Delete::builder().quiet(false);
    for index in 0..batch.len() {
        let (key, version) = batch.object(index);
        let object = ObjectIdentifier::builder().key(key);
        let object = object.set_version_id(some(version)).build().ok()?;
        delete = delete.objects(object);
    }
    delete.build().ok()
}

fn checksum(part: &UploadPartOutput, kind: Checksum) -> Option<&str> {
    match kind {
        Checksum::Md5 => None,
        Checksum::Crc32 => part.checksum_crc32(),
        Checksum::Crc32c => part.checksum_crc32_c(),
        Checksum::Crc64Nvme => part.checksum_crc64_nvme(),
        Checksum::Sha1 => part.checksum_sha1(),
        Checksum::Sha256 => part.checksum_sha256(),
    }
}

fn completed(number: u32, etag: &str, kind: Checksum, sum: Option<&str>) -> CompletedPart {
    let part = CompletedPart::builder()
        .part_number(number as i32)
        .e_tag(etag);
    let sum = sum.map(str::to_owned);
    let part = match kind {
        Checksum::Md5 => part,
        Checksum::Crc32 => part.set_checksum_crc32(sum),
        Checksum::Crc32c => part.set_checksum_crc32_c(sum),
        Checksum::Crc64Nvme => part.set_checksum_crc64_nvme(sum),
        Checksum::Sha1 => part.set_checksum_sha1(sum),
        Checksum::Sha256 => part.set_checksum_sha256(sum),
    };
    part.build()
}

/// The request for a new upload. Each of its attempts can have started one.
struct Start<'a> {
    lane: &'a Lane,
    exchange: &'a Exchange,
    /// Somebody knows what the last attempt has done, or says for the request
    /// that it got no answer.
    known: bool,
}

impl Drop for Start<'_> {
    fn drop(&mut self) {
        let state = self.exchange.state();
        let last = state.doubt() || (200..300).contains(&state.status);
        let told = self.known && (last || state.status == 0);
        let unknown = (state.doubts + u64::from(last)).saturating_sub(u64::from(told));
        self.lane.shared.unknown.fetch_add(unknown, Relaxed);
    }
}

/// An upload that somebody has to end. If its lane has no time for that, the
/// end of the step does it.
struct Upload {
    shared: Arc<Shared>,
    client: Client,
    site: usize,
    /// The bucket, the key and the ID, until it has an end.
    names: Option<[String; 3]>,
}

impl Upload {
    async fn abort(mut self) {
        if let Some(names) = &self.names
            && abort(&self.shared, &self.client, names).await
        {
            self.names = None;
        }
    }
}

impl Drop for Upload {
    fn drop(&mut self) {
        if let Some(names) = self.names.take() {
            self.shared.open.lock().unwrap().push((self.site, names));
        }
    }
}

/// Whether the upload is gone.
async fn abort(shared: &Shared, client: &Client, [bucket, key, id]: &[String; 3]) -> bool {
    let exchange = Exchange::new(true);
    let request = client.abort_multipart_upload();
    let request = request.bucket(bucket).key(key).upload_id(id);
    let result: Result<_, Failed> = async { ask!(request, exchange, NO_HEADERS) }.await;
    let status = exchange.state().status;
    if status == 0 {
        shared.lose(
            &result
                .as_ref()
                .err()
                .map(|Failed(reason)| Failed(reason.clone())),
        );
    }
    result.is_ok() || status == 404
}

/// Abort what the lanes have left, and say how many of them may still be open.
pub fn clean_up(shared: &Arc<Shared>) -> usize {
    let open = std::mem::take(&mut *shared.open.lock().unwrap());
    if open.is_empty() {
        return 0;
    }
    let (all, shared) = (open.len(), shared.clone());
    let work = move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build();
        let Ok(runtime) = runtime else { return 0 };
        let gone = runtime.block_on(async move {
            let clients = shared.clients();
            let mut gone = 0;
            // Another endpoint need not know the upload.
            let ends = open
                .iter()
                .map(|(site, names)| abort(&shared, &clients[*site], names));
            let ends = stream::iter(ends);
            let mut ends = ends.buffer_unordered(ENDS_AT_ONCE);
            let _ = tokio::time::timeout(CLEANUP, async {
                while let Some(ended) = ends.next().await {
                    gone += usize::from(ended);
                }
            })
            .await;
            gone
        });
        // Nor does anybody wait for a name server.
        runtime.shutdown_background();
        gone
    };
    // The thread of the caller can have a runtime already.
    let gone = std::thread::spawn(work).join().unwrap_or(0);
    all - gone
}
