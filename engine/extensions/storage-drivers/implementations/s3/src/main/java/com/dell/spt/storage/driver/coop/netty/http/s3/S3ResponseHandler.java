package com.dell.spt.storage.driver.coop.netty.http.s3;

import com.dell.spt.base.integrity.IntegrityResponseObserver;
import com.dell.spt.base.integrity.IntegrityVerificationResult;
import com.dell.spt.base.integrity.IntegrityTerminalException;
import com.dell.spt.base.item.Item;
import com.dell.spt.base.item.op.OpType;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.item.op.composite.data.CompositeDataOperation;
import com.dell.spt.base.item.op.deletion.DeleteRequestOperation;
import com.dell.spt.base.item.op.deletion.DeleteTransportResult;
import com.dell.spt.base.item.op.partial.data.PartialDataOperation;
import com.dell.spt.base.item.op.list.ListOperation;
import com.dell.spt.base.logging.LogUtil;
import com.dell.spt.base.logging.Loggers;

import com.dell.spt.storage.driver.coop.netty.http.HttpResponseHandlerBase;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufInputStream;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaders;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpStatusClass;
import io.netty.util.Attribute;
import io.netty.util.AttributeKey;

import org.apache.logging.log4j.Level;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.xml.parsers.ParserConfigurationException;
import org.xml.sax.SAXException;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.nio.charset.StandardCharsets.UTF_8;

/**
Created by andrey on 25.11.16.
*/
public final class S3ResponseHandler<I extends Item, O extends Operation<I>>
				extends HttpResponseHandlerBase<I, O> {

	private static final AttributeKey<ByteBuf> CONTENT_ATTR_KEY = AttributeKey.newInstance(
					"content");
	/** The body of a multipart (composite) operation's response, kept up to {@link #MAX_MULTIPART_RESPONSE_BYTES}. */
	private static final AttributeKey<ByteBuf> MULTIPART_RESPONSE_ATTR_KEY = AttributeKey.newInstance(
					"spt-multipart-response");
	private static final AttributeKey<DeleteResponseBuffer> DELETE_RESPONSE_ATTR_KEY = AttributeKey.newInstance("spt-delete-response");
	private static final AttributeKey<ListResponseSpool> LIST_CONTENT_ATTR_KEY = AttributeKey.newInstance(
					"spt-list-content");
	private static final AttributeKey<IntegrityResponseObserver> INTEGRITY_OBSERVER_ATTR_KEY = AttributeKey.newInstance("spt-integrity-observer");
	private static final AttributeKey<Boolean> OUT_OF_BAND_READ_ATTR_KEY = AttributeKey.newInstance("spt-integrity-out-of-band-read");
	/** The start of a failed flat response's body, kept only once its status has failed. */
	private static final AttributeKey<ByteBuf> FAILED_RESPONSE_ATTR_KEY = AttributeKey.newInstance("spt-failed-response");
	/**
	 * The start of a copy's 2xx response body, up to {@link #COMPLETION_ERROR_SCAN_BYTES}: S3 may answer
	 * a copy {@code 200 OK} and then report its failure in an {@code <Error>} document.
	 */
	private static final AttributeKey<ByteBuf> COPY_RESPONSE_ATTR_KEY = AttributeKey.newInstance("spt-copy-response");
	private static final int MIN_CONTENT_SIZE = 0x100;
	private static final int MAX_CONTENT_SIZE = 0x400;
	/**
	 * How much of a multipart initiation, completion or abort response body is read; the rest is
	 * dropped. An initiation answer is about 1.3 KiB for a 1024-byte key, and about 6.5 KiB when every
	 * key byte is XML-escaped; a completion's error is looked for in its first {@link
	 * #COMPLETION_ERROR_SCAN_BYTES} bytes. 64 KiB leaves ample room for both and bounds what a broken
	 * target can make one connection keep.
	 */
	static final int MAX_MULTIPART_RESPONSE_BYTES = 64 * 1024;
	private static final int DELETE_RESPONSE_INITIAL_BUFFER_BYTES = 4 * 1024;
	private static final int MAX_DELETE_RESPONSE_BYTES = 16 * 1024 * 1024;
	private static final AtomicIntegerArray DELETE_RESPONSE_DIAGNOSTICS = new AtomicIntegerArray(DeleteResponseDiagnosticClass.values().length);
	private static final AtomicInteger ACTIVE_LIST_SPOOLS = new AtomicInteger();
	/**
	 * How much of a 2xx completion body is read for an S3 {@code <Error>} root and its {@code <Code>}:
	 * room for an error document after the keep-alive whitespace of a slow completion.
	 */
	static final int COMPLETION_ERROR_SCAN_BYTES = 4 * 1024;
	/** The S3 error codes of a completion that may succeed if the whole upload is tried again. */
	static final Set<String> TRANSIENT_COMPLETION_ERROR_CODES = Set.of(
					"InternalError", "ServiceUnavailable", "SlowDown", "RequestTimeout");
	/** How a missing, empty or truncated completion or copy error code is logged; it maps to RESP_FAIL_SVC. */
	static final String MISSING_ERROR_CODE = "(missing)";
	/** How a completion or copy error code that is too long or not a plain S3 code name is logged; it maps to RESP_FAIL_CLIENT. */
	static final String UNREADABLE_ERROR_CODE = "(unreadable)";
	/** The longest completion error code logged as it is; S3 code names are far shorter. */
	static final int MAX_LOGGED_ERROR_CODE_LENGTH = 64;
	/** How many distinct completion error codes one driver, so one step, logs. */
	static final int MAX_LOGGED_COMPLETION_ERROR_CODES = 16;
	private static final byte[] XML_DECLARATION_START = "<?xml".getBytes(US_ASCII);
	private static final byte[] XML_DECLARATION_END = "?>".getBytes(US_ASCII);
	private static final byte[] ERROR_ROOT_START = "<Error".getBytes(US_ASCII);
	private static final byte[] CODE_START = "<Code>".getBytes(US_ASCII);
	private static final byte[] MESSAGE_START = "<Message>".getBytes(US_ASCII);
	/**
	 * How much of a failed response's body is kept and read for its S3 {@code <Code>} and {@code
	 * <Message>}: an S3 error document names both in its first few hundred bytes.
	 */
	static final int FAILED_RESPONSE_SCAN_BYTES = 1024;
	/** The longest S3 error message logged; a longer one is cut and ends with {@value #CUT_MARK}. */
	static final int MAX_LOGGED_ERROR_MESSAGE_LENGTH = 256;
	static final String CUT_MARK = "...";
	private static final Pattern PATTERN_UPLOAD_ID = Pattern.compile(
					"<UploadId>([^<]+)</UploadId>", Pattern.MULTILINE);

	private enum DeleteResponseDiagnosticClass {
		BODY_LIMIT, EMPTY_BODY, ENTRY_LIMIT, INPUT_IO, INVALID_ENTRY, INVALID_STRUCTURE, MALFORMED_XML, PARSER_CONFIGURATION
	}

	private enum DeleteResponseStructuralContext {
		DOCUMENT, RESPONSE_BUFFER, RESPONSE_STREAM, XML_PARSER
	}

	private static final class DeleteResponseBuffer implements AutoCloseable {
		private ByteBuf content;
		private boolean overflow;

		private void append(final Channel channel, final ByteBuf chunk) {
			if (overflow) {
				return;
			}
			if (content == null) {
				content = channel.alloc().buffer(
								Math.min(chunk.readableBytes(), DELETE_RESPONSE_INITIAL_BUFFER_BYTES),
								MAX_DELETE_RESPONSE_BYTES);
			}
			if ((long) content.readableBytes() + chunk.readableBytes() > MAX_DELETE_RESPONSE_BYTES) {
				overflow = true;
				content.release();
				content = null;
				return;
			}
			content.writeBytes(chunk, chunk.readerIndex(), chunk.readableBytes());
		}

		@Override
		public void close() {
			if (content != null) {
				content.release();
				content = null;
			}
		}
	}

	private static final class ListResponseSpool implements AutoCloseable {
		private final Path path;
		private OutputStream output;
		private long size;
		private boolean closed;

		private ListResponseSpool() throws IOException {
			path = Files.createTempFile("spt-list-response-", ".xml");
			try {
				output = Files.newOutputStream(path);
			} catch (final IOException e) {
				Files.deleteIfExists(path);
				throw e;
			}
			ACTIVE_LIST_SPOOLS.incrementAndGet();
		}

		private void write(final ByteBuf content) throws IOException {
			final int length = content.readableBytes();
			if (size + length > S3Api.MAX_LIST_RESPONSE_SPOOL_BYTES) {
				throw new IOException("LIST response exceeds the bounded 16 MiB parser spool");
			}
			content.readBytes(output, length);
			size += length;
		}

		private InputStream openInput() throws IOException {
			closeOutput();
			return Files.newInputStream(path);
		}

		private long size() {
			return size;
		}

		private void closeOutput() throws IOException {
			if (output != null) {
				output.close();
				output = null;
			}
		}

		@Override
		public void close() throws IOException {
			if (closed) {
				return;
			}
			closed = true;
			IOException failure = null;
			try {
				closeOutput();
			} catch (final IOException e) {
				failure = e;
			}
			try {
				Files.deleteIfExists(path);
			} catch (final IOException e) {
				if (failure == null) {
					failure = e;
				} else {
					failure.addSuppressed(e);
				}
			} finally {
				ACTIVE_LIST_SPOOLS.decrementAndGet();
			}
			if (failure != null) {
				throw failure;
			}
		}
	}

	static int activeListSpoolCount() {
		return ACTIVE_LIST_SPOOLS.get();
	}

	/**
	 * Whether {@code channel} has ever kept a failed response's body; tests check that a success, or a
	 * refusal with no body, keeps none.
	 */
	static boolean keptFailedResponse(final Channel channel) {
		return channel.hasAttr(FAILED_RESPONSE_ATTR_KEY);
	}

	/** Whether {@code channel} has ever kept a copy's response body; tests check that other operations keep none. */
	static boolean keptCopyResponse(final Channel channel) {
		return channel.hasAttr(COPY_RESPONSE_ATTR_KEY);
	}

	/** The copy response buffer {@code channel} holds now, or {@code null}; tests check that it is released. */
	static ByteBuf heldCopyResponse(final Channel channel) {
		return channel.hasAttr(COPY_RESPONSE_ATTR_KEY) ? channel.attr(COPY_RESPONSE_ATTR_KEY).get() : null;
	}

	static void resetDeleteResponseDiagnosticsForTest() {
		for (int index = 0; index < DELETE_RESPONSE_DIAGNOSTICS.length(); index++) {
			DELETE_RESPONSE_DIAGNOSTICS.set(index, 0);
		}
	}

	private final S3StorageDriver<I, O> s3Driver;
	private final boolean versioningEnabled;
	private final String checksumHeader; // e.g. "x-amz-checksum-crc32c", or null if disabled
	/**
	 * Whether the channel's current response has a failed HTTP status, set by {@link
	 * #handleResponseStatus} at the start of every response. The handler is one per channel and Netty
	 * runs a channel's handlers on its event loop, so a plain field serves; reading it keeps the
	 * success path free of the operation's {@code volatile} status.
	 */
	private boolean responseFailed;
	/**
	 * Whether the channel's current response answers a copy, decided once by {@link
	 * #handleResponseStatus} at the start of every response. A plain field for the reason above: each
	 * chunk and the finish of every other response then test one field, with no operation-type test.
	 */
	private boolean copyResponse;

	public S3ResponseHandler(final S3StorageDriver<I, O> driver, final boolean verifyFlag,
					final boolean versioningEnabled, final String checksumHeader) {
		super(driver, verifyFlag);
		this.s3Driver = driver;
		this.versioningEnabled = versioningEnabled;
		this.checksumHeader = checksumHeader;
	}

	@Override
	protected boolean handleResponseStatus(
					final O op,
					final HttpStatusClass statusClass,
					final HttpResponseStatus responseStatus) {
		if (!(op instanceof DeleteRequestOperation)) {
			final boolean succeeded = super.handleResponseStatus(op, statusClass, responseStatus);
			responseFailed = !succeeded;
			copyResponse = op.type() == OpType.CREATE && isCopy(op);
			return succeeded;
		}
		// Dedicated DELETE artifacts carry the actionable result. Avoid the inherited per-request
		// warning here: it would repeat under load and serialize the representative first key.
		final Operation.Status status = responseOperationStatus(statusClass, responseStatus);
		op.status(status);
		final boolean succeeded = Operation.Status.SUCC.equals(status);
		responseFailed = !succeeded;
		copyResponse = false;
		warnFailure = true;
		return succeeded;
	}

	@Override
	protected final void handleResponseHeaders(final Channel channel, final O op, final HttpHeaders respHeaders) {
		if (op instanceof PartialDataOperation && OpType.CREATE.equals(op.type())) {
			// Capture part ETags for MPU write — needed for CompleteMultipartUpload XML body.
			// On error responses the server omits the ETag header; skip recording in that case
			// (the part will be retried, and the contextData map rejects null values).
			final String eTag = respHeaders.get(HttpHeaderNames.ETAG);
			if (eTag != null && !eTag.isBlank()) {
				final PartialDataOperation subTask = (PartialDataOperation) op;
				final CompositeDataOperation mpuTask = subTask.parent();
				final int partNum = subTask.partNumber() + 1;
				mpuTask.put(Integer.toString(partNum), eTag);
				// Capture per-part checksum value if the server echoed one back
				if (checksumHeader != null) {
					final String checksumVal = respHeaders.get(checksumHeader);
					if (checksumVal != null) {
						mpuTask.put(S3Api.KEY_PART_CHECKSUM_PREFIX + partNum, checksumVal);
					}
				}
			} else if (!responseFailed && Operation.Status.SUCC.equals(op.status())
							&& (s3Driver == null || !s3Driver.defersPartETagCheck(channel, op, eTag != null))) {
				// A 2xx part reply without an ETag cannot be named in the completion, so the part fails.
				failPartWithoutETag(s3Driver, op, eTag != null);
			}
		}
		final String versionId = respHeaders.get("x-amz-version-id");
		if (versionId != null) {
			op.returnedVersionId(versionId);
		}
		final String requestId = respHeaders.get("x-amz-request-id");
		if (requestId != null) {
			op.responseRequestId(requestId);
		}
		final boolean integrityEnabled = s3Driver != null && s3Driver.integrityMetadataEnabledForResponse();
		if (versioningEnabled
						&& !integrityEnabled
						&& versionId != null
						&& !(op instanceof DeleteRequestOperation)) {
			final Item item = op.item();
			final String name = item.name();
			// A name without a suffix appends, as it always did. The request builder never renames a
			// key~versionId item, so on the route that splits it the suffix is replaced. The ~ test only
			// skips that split for a name with no ~ at all: withLegacyVersion appends to a name whose
			// only ~ is in its path, as the other branch does.
			item.name(name.indexOf('~') >= 0 && s3Driver != null && s3Driver.namesLegacyVersion(op)
							? S3StorageDriver.withLegacyVersion(name, versionId)
							: name + "~" + versionId);
		}
		if (integrityEnabled
						&& channel != null
						&& OpType.READ.equals(op.type())
						&& op.status() == Operation.Status.SUCC
						&& op instanceof com.dell.spt.base.item.op.data.DataOperation
						&& !(op instanceof PartialDataOperation)
						&& !(op instanceof CompositeDataOperation)) {
			final boolean outOfBand = s3Driver.observesIntegrityReadBodyOutOfBand(op);
			channel.attr(OUT_OF_BAND_READ_ATTR_KEY).set(outOfBand);
			final Long contentLength = outOfBand
							? null
							: parseContentLength(respHeaders);
			channel.attr(INTEGRITY_OBSERVER_ATTR_KEY).set(
							new IntegrityResponseObserver(respHeaders, contentLength));
		}
	}

	@Override
	protected final void handleResponseContentChunk(final Channel channel, final O op, final ByteBuf contentChunk)
					throws IOException {
		if (channel != null) {
			final IntegrityResponseObserver observer = channel.attr(INTEGRITY_OBSERVER_ATTR_KEY).get();
			if (observer != null && contentChunk.isReadable()) {
				for (final var buffer : contentChunk.nioBuffers()) {
					observer.onBody(buffer);
				}
			}
		}
		if (op instanceof DeleteRequestOperation deleteOperation) {
			bufferDeleteResponse(channel, deleteOperation, contentChunk);
		} else if (op instanceof CompositeDataOperation) {
			bufferMultipartResponseChunk(channel, contentChunk);
		} else if (op instanceof ListOperation) {
			final ListOperation<?> listOp = (ListOperation<?>) op;
			markListDataResponseStart(listOp, contentChunk.readableBytes());
			if (integrityListDiscovery()) {
				bufferListContent(channel, listOp, contentChunk);
			} else {
				handleInitMultipartUploadResponseContentChunk(channel, contentChunk);
			}
		} else {
			if (responseFailed) {
				bufferFailedResponse(channel, contentChunk);
			} else if (copyResponse) {
				bufferCopyResponse(channel, contentChunk);
			}
			super.handleResponseContentChunk(channel, op, contentChunk);
		}
	}

	/** Whether a CREATE is a copy: it has a source path, as the request builder decides. */
	private static boolean isCopy(final Operation<?> op) {
		final String srcPath = op.srcPath();
		return srcPath != null && !srcPath.isEmpty();
	}

	/**
	 * Keeps the first {@link #COMPLETION_ERROR_SCAN_BYTES} bytes of a copy's 2xx response body, for {@link
	 * #copyFailureStatus}, without consuming the chunk; the rest is dropped and the buffer never grows
	 * past that bound. The buffer is made on the copy's first readable chunk and released when its
	 * response finishes. A body ended by the connection's close still finishes: the HTTP codec emits
	 * its last content when the channel goes inactive, after the close. On an abnormal close with no
	 * finish, the unpooled heap buffer is left to the garbage collector with the channel, as the failed
	 * response buffer is.
	 */
	private static void bufferCopyResponse(final Channel channel, final ByteBuf contentChunk) {
		if (channel == null || !contentChunk.isReadable()) {
			return;
		}
		final Attribute<ByteBuf> bodyAttr = channel.attr(COPY_RESPONSE_ATTR_KEY);
		ByteBuf body = bodyAttr.get();
		if (body == null) {
			// the attribute is only used on the channel's event loop, so no compare-and-set is needed
			body = Unpooled.buffer(Math.min(contentChunk.readableBytes(), COMPLETION_ERROR_SCAN_BYTES), COMPLETION_ERROR_SCAN_BYTES);
			bodyAttr.set(body);
		}
		final int length = Math.min(body.maxWritableBytes(), contentChunk.readableBytes());
		if (length > 0) {
			body.writeBytes(contentChunk, contentChunk.readerIndex(), length);
		}
	}

	/**
	 * Keeps the first {@link #FAILED_RESPONSE_SCAN_BYTES} bytes of a failed flat response's body, for
	 * {@link #logFailedResponse}, without consuming the chunk. Only a response whose HTTP status failed
	 * is kept, whatever verification later makes of its status, so a 2xx body that fails verification
	 * is not taken for an error document.
	 */
	private static void bufferFailedResponse(final Channel channel, final ByteBuf contentChunk) {
		if (channel == null || !contentChunk.isReadable()) {
			return;
		}
		final Attribute<ByteBuf> bodyAttr = channel.attr(FAILED_RESPONSE_ATTR_KEY);
		ByteBuf body = bodyAttr.get();
		if (body == null) {
			body = Unpooled.buffer(Math.min(contentChunk.readableBytes(), FAILED_RESPONSE_SCAN_BYTES), FAILED_RESPONSE_SCAN_BYTES);
			bodyAttr.set(body);
		}
		final int length = Math.min(body.maxWritableBytes(), contentChunk.readableBytes());
		if (length > 0) {
			body.writeBytes(contentChunk, contentChunk.readerIndex(), length);
		}
	}

	private static void bufferDeleteResponse(
					final Channel channel,
					final DeleteRequestOperation operation,
					final ByteBuf contentChunk) {
		if (operation.deleteRequest().targets().size() == 1
						|| operation.status() != Operation.Status.SUCC
						|| !contentChunk.isReadable()) {
			return;
		}
		final Attribute<DeleteResponseBuffer> responseAttr = channel.attr(DELETE_RESPONSE_ATTR_KEY);
		DeleteResponseBuffer response = responseAttr.get();
		if (response == null) {
			response = new DeleteResponseBuffer();
			responseAttr.set(response);
		}
		response.append(channel, contentChunk);
	}

	static IntegrityVerificationResult finishOutOfBandIntegrityRead(
					final Channel channel, final java.nio.ByteBuffer body) {
		if (channel == null) {
			return null;
		}
		final IntegrityResponseObserver observer = channel.attr(INTEGRITY_OBSERVER_ATTR_KEY).getAndSet(null);
		if (observer == null) {
			return null;
		}
		observer.onBody(body);
		return observer.finish();
	}

	static void discardOutOfBandIntegrityRead(final Channel channel) {
		if (channel != null) {
			channel.attr(INTEGRITY_OBSERVER_ATTR_KEY).getAndSet(null);
		}
	}

	static void discardListResponse(final Channel channel) throws IOException {
		if (channel == null) {
			return;
		}
		final ListResponseSpool spool = channel.attr(LIST_CONTENT_ATTR_KEY).getAndSet(null);
		if (spool != null) {
			spool.close();
		}
	}

	private static Long parseContentLength(final HttpHeaders headers) {
		final String value = headers.get(HttpHeaderNames.CONTENT_LENGTH);
		if (value == null) {
			return null;
		}
		try {
			return Long.valueOf(value);
		} catch (final NumberFormatException ignored) {
			return null;
		}
	}

	private void markListDataResponseStart(final ListOperation<?> op, final int chunkSize) {
		if (chunkSize > 0 && op.respDataTimeStart() == 0) {
			try {
				op.startDataResponse();
			} catch (final IllegalStateException e) {
				LogUtil.exception(Level.DEBUG, e, "{}", op.toString());
			}
		}
	}

	private void bufferListContent(
					final Channel channel, final ListOperation<?> op, final ByteBuf contentChunk) {
		final Attribute<ListResponseSpool> contentAttr = channel.attr(LIST_CONTENT_ATTR_KEY);
		ListResponseSpool spool = contentAttr.get();
		try {
			if (spool == null) {
				spool = new ListResponseSpool();
				contentAttr.set(spool);
			}
			spool.write(contentChunk);
		} catch (final IOException e) {
			contentAttr.set(null);
			if (spool != null) {
				try {
					spool.close();
				} catch (final IOException cleanupFailure) {
					e.addSuppressed(cleanupFailure);
				}
			}
			throw recordListFailure(op, "failed to spool bounded LIST response", e);
		}
	}

	/**
	 * Keeps a multipart response's body up to {@link #MAX_MULTIPART_RESPONSE_BYTES}. The buffer is the
	 * channel's, made on its first multipart response and cleared at each finish; a chunk that does not
	 * fit is cut to the room left, and once the buffer is full every later chunk is dropped, so the body
	 * kept is always a prefix of the one sent. The overflow is warned about once per driver.
	 */
	private void bufferMultipartResponseChunk(final Channel channel, final ByteBuf contentChunk) {
		final Attribute<ByteBuf> contentAttr = channel.attr(MULTIPART_RESPONSE_ATTR_KEY);
		ByteBuf content = contentAttr.get();
		if (content == null) {
			// the attribute is only used on the channel's event loop, so no compare-and-set is needed
			content = Unpooled.buffer(MIN_CONTENT_SIZE, MAX_MULTIPART_RESPONSE_BYTES);
			contentAttr.set(content);
		}
		try {
			content.writeBytes(contentChunk);
		} catch (final IndexOutOfBoundsException e) {
			// the capped buffer refuses a chunk that does not fit whole, before writing any of it
			final int room = content.maxWritableBytes();
			if (room > 0) {
				content.writeBytes(contentChunk, room);
			}
			if (s3Driver == null || s3Driver.claimMultipartResponseOverflowWarning()) {
				Loggers.ERR.warn(
								"A multipart response body is longer than {} bytes; only its first {} bytes are read"
												+ " (logged once per step)",
								MAX_MULTIPART_RESPONSE_BYTES,
								MAX_MULTIPART_RESPONSE_BYTES);
			}
		}
	}

	private void handleInitMultipartUploadResponseContentChunk(
					final Channel channel, final ByteBuf contentChunk) {
		// expect the XML data which is not large (up to 1KB)
		final Attribute<ByteBuf> contentAttr = channel.attr(CONTENT_ATTR_KEY);
		contentAttr.compareAndSet(null, Unpooled.buffer(MIN_CONTENT_SIZE));
		final ByteBuf content = contentAttr.get();
		try {
			content.writeBytes(contentChunk);
		} catch (final IndexOutOfBoundsException e) {
			LogUtil.exception(
							Level.WARN, e, "HTTP content input buffer overflow, expected no more than {} bytes",
							MAX_CONTENT_SIZE);
		}
	}

	@Override
	protected final void handleResponseContentFinish(final Channel channel, final O op) {
		final boolean outOfBand = Boolean.TRUE.equals(
						channel.attr(OUT_OF_BAND_READ_ATTR_KEY).getAndSet(null));
		final Attribute<IntegrityResponseObserver> observerAttr = channel.attr(INTEGRITY_OBSERVER_ATTR_KEY);
		final IntegrityResponseObserver observer = outOfBand && op.status() == Operation.Status.SUCC
						? observerAttr.get()
						: observerAttr.getAndSet(null);
		if (observer != null && op.status() == Operation.Status.SUCC && !outOfBand) {
			final var result = observer.finish();
			op.integrityVerificationResult(result);
			s3Driver.recordIntegrityReadResultFromResponse(result);
			if (!result.verified()) {
				op.status(Operation.Status.RESP_FAIL_CORRUPT);
			}
		}
		if (op instanceof DeleteRequestOperation deleteOperation) {
			finishDeleteResponse(channel, deleteOperation);
		} else if (op instanceof ListOperation) {
			if (integrityListDiscovery()) {
				finishListResponse(channel, (ListOperation<?>) op);
			} else {
				finishOrdinaryListResponse(channel, (ListOperation<?>) op);
			}
		} else if (op instanceof CompositeDataOperation mpuOp) {
			// a multipart response's body is only ever kept in its own buffer
			final ByteBuf content = channel.hasAttr(MULTIPART_RESPONSE_ATTR_KEY)
							? channel.attr(MULTIPART_RESPONSE_ATTR_KEY).get()
							: null;
			if (content != null && content.readableBytes() > 0) {
				if (responseFailed) {
					logFailedResponse(op, content);
				}
				if (!mpuOp.allSubOperationsDone()) {
					// this is an MPU init response
					final String contentStr = content.toString(UTF_8);
					final Matcher m = PATTERN_UPLOAD_ID.matcher(contentStr);
					final String uploadId = m.find() ? m.group(1) : null;
					if (uploadId != null && !uploadId.isBlank()) {
						channel.attr(S3Api.KEY_ATTR_UPLOAD_ID).set(uploadId);
					} else if (isSucceededInitiation(mpuOp)) {
						logUploadIdNotFound(op, content);
					}
				} else {
					final Operation.Status failure = completionFailureStatus(
									mpuOp, content, s3Driver == null ? null : s3Driver.completionErrorCodeLog());
					if (failure != null) {
						op.status(failure);
					}
				}
				content.clear();
			} else if (!mpuOp.allSubOperationsDone() && isSucceededInitiation(mpuOp)) {
				logUploadIdNotFound(op, null);
			}
		} else if (responseFailed) {
			// The error body follows the status line's decision: both at WARN, or both at DEBUG.
			finishFailedResponse(channel, op, warnFailure);
		} else if (copyResponse) {
			finishCopyResponse(channel, op);
		}
		super.handleResponseContentFinish(channel, op);
	}

	/**
	 * Whether the response of {@code mpuOp}, whose parts are not done, answered its initiation with
	 * success. A refusal has logged its status and code lines, and an abort or a ranged update is not
	 * an initiation.
	 */
	private boolean isSucceededInitiation(final CompositeDataOperation<?> mpuOp) {
		return !responseFailed && mpuOp.get(S3Api.KEY_MPU_ABORT) == null && OpType.CREATE.equals(mpuOp.type())
						&& Operation.Status.SUCC.equals(mpuOp.status());
	}

	/**
	 * Fails the copy {@code op} when the target answered 2xx with an S3 {@code <Error>} document, as
	 * {@link #copyFailureStatus} decides, before the driver completes it; then releases the copy's
	 * buffer. A copy answered with no body kept none.
	 */
	private void finishCopyResponse(final Channel channel, final O op) {
		if (!channel.hasAttr(COPY_RESPONSE_ATTR_KEY)) {
			return; // no copy on this channel had a body
		}
		final ByteBuf body = channel.attr(COPY_RESPONSE_ATTR_KEY).getAndSet(null);
		if (body == null) {
			return;
		}
		try {
			final Operation.Status failure = copyFailureStatus(op, body, s3Driver == null ? null : s3Driver.copyErrorCodeLog());
			if (failure != null) {
				op.status(failure);
			}
		} finally {
			body.release();
		}
	}

	/**
	 * Logs a 2xx initiation response without an upload ID, or with a blank one: the first one of the
	 * driver's step at WARN, as one line with the operation and an excerpt of the body's first {@link
	 * #FAILED_RESPONSE_SCAN_BYTES} bytes after any leading XML whitespace, made safe by {@link #loggableText}, or {@value
	 * #MISSING_ERROR_CODE} for a {@code null} or empty body; later ones at DEBUG with the operation only.
	 * Each such operation already fails, so the step's counts name them all.
	 */
	private void logUploadIdNotFound(final Operation<?> op, final ByteBuf content) {
		if (s3Driver == null || s3Driver.claimUploadIdNotFoundWarning()) {
			final String excerpt;
			if (content == null) {
				excerpt = "";
			} else {
				final int start = skipXmlWhitespace(content, content.readerIndex(), content.writerIndex());
				final int end = Math.min(content.writerIndex(), start + FAILED_RESPONSE_SCAN_BYTES);
				excerpt = loggableText(content.toString(start, end - start, UTF_8), end == content.writerIndex());
			}
			Loggers.ERR.warn(
							"{}: Upload id not found in the multipart initiation response, which starts: {} (logged once per step)",
							op.toString(),
							excerpt.isEmpty() ? MISSING_ERROR_CODE : excerpt);
		} else {
			Loggers.ERR.debug("{}: Upload id not found in the multipart initiation response", op.toString());
		}
	}

	/**
	 * Fails a part attempt answered 2xx with an {@code ETag} header that is missing, empty or blank as
	 * {@code RESP_FAIL_NOT_FOUND}, and logs it: the first one of the driver's step at WARN, with the
	 * part's S3 part number and whether the header was missing or empty (the decoder trims a blank
	 * value to empty); later ones at DEBUG. Without a driver each is logged at WARN. The upload fails
	 * with the part once the part runs out of retries.
	 */
	static void failPartWithoutETag(
					final S3StorageDriver<?, ?> driver, final Operation<?> op, final boolean headerPresent) {
		op.status(Operation.Status.RESP_FAIL_NOT_FOUND);
		final int partNumber = ((PartialDataOperation<?>) op).partNumber() + 1;
		if (driver == null || driver.claimPartETagNotFoundWarning()) {
			Loggers.ERR.warn(
							"{}: ETag not found in the multipart part upload response (part number {}, ETag header: {}) (logged once per step)",
							op.toString(),
							partNumber,
							headerPresent ? "(empty)" : MISSING_ERROR_CODE);
		} else {
			Loggers.ERR.debug(
							"{}: ETag not found in the multipart part upload response (part number {})",
							op.toString(), partNumber);
		}
	}

	private static void finishFailedResponse(final Channel channel, final Operation<?> op, final boolean warn) {
		if (!channel.hasAttr(FAILED_RESPONSE_ATTR_KEY)) {
			return; // no body was kept on this channel
		}
		final ByteBuf body = channel.attr(FAILED_RESPONSE_ATTR_KEY).getAndSet(null);
		if (body != null) {
			try {
				logFailedResponse(op, body, warn);
			} finally {
				body.release();
			}
		}
	}

	/**
	 * Logs to {@code errors.log} the S3 {@code <Code>} and {@code <Message>} of a failed response's
	 * body, read from its first {@link #FAILED_RESPONSE_SCAN_BYTES} bytes, after the status line logged
	 * when the response started. The code is logged as {@link #loggableErrorCode} gives it, the message
	 * cut to {@link #MAX_LOGGED_ERROR_MESSAGE_LENGTH} characters with every control, line separator and
	 * format character made a space, so neither can break or forge a log line; either one not found is logged {@link
	 * #MISSING_ERROR_CODE}. An empty body logs nothing. It reads the body without consuming it and
	 * leaves the operation as it is.
	 */
	static void logFailedResponse(final Operation<?> op, final ByteBuf content) {
		logFailedResponse(op, content, true);
	}

	/**
	 * {@link #logFailedResponse(Operation, ByteBuf)} at WARN, or at DEBUG when {@code warn} is false: the
	 * status line of the same response was limited as a repeated missing object.
	 */
	static void logFailedResponse(final Operation<?> op, final ByteBuf content, final boolean warn) {
		final int start = content.readerIndex();
		final int end = Math.min(content.writerIndex(), start + FAILED_RESPONSE_SCAN_BYTES);
		if (start >= end) {
			return;
		}
		Loggers.ERR.log(
						warn ? Level.WARN : Level.DEBUG,
						"{}: S3 error code {}, message: {}",
						op.toString(),
						loggableErrorCode(errorCode(content, start, end)),
						errorMessage(content, start, end));
	}

	/** The loggable text of the first {@code <Message>} element in {@code [from, end)}; see {@link #logFailedResponse}. */
	private static String errorMessage(final ByteBuf content, final int from, final int end) {
		final int element = indexOf(content, from, end, MESSAGE_START);
		if (element < 0) {
			return MISSING_ERROR_CODE;
		}
		final int valueStart = skipXmlWhitespace(content, element + MESSAGE_START.length, end);
		final int valueEnd = content.indexOf(valueStart, end, (byte) '<');
		final boolean complete = valueEnd >= 0;
		final String message = loggableText(
						content.toString(valueStart, (complete ? valueEnd : end) - valueStart, UTF_8), complete);
		return message.isEmpty() ? MISSING_ERROR_CODE : message;
	}

	/**
	 * Target-sent {@code raw} text made safe for one log line: cut to {@link
	 * #MAX_LOGGED_ERROR_MESSAGE_LENGTH} characters, every control, line separator and format character
	 * made a space, and stripped. It ends with {@value #CUT_MARK} when it was cut or {@code raw} is not
	 * {@code complete}, and is empty when nothing but spaces is left.
	 */
	private static String loggableText(final String raw, final boolean complete) {
		final var text = new StringBuilder(Math.min(raw.length(), MAX_LOGGED_ERROR_MESSAGE_LENGTH) + CUT_MARK.length());
		for (int i = 0; i < raw.length() && text.length() < MAX_LOGGED_ERROR_MESSAGE_LENGTH; i++) {
			final char c = raw.charAt(i);
			text.append(Character.isISOControl(c) || c == '\u2028' || c == '\u2029'
							|| Character.getType(c) == Character.FORMAT ? ' ' : c);
		}
		final boolean cut = !complete || text.length() < raw.length();
		if (cut && text.length() > 0 && Character.isHighSurrogate(text.charAt(text.length() - 1))) {
			text.setLength(text.length() - 1); // the cut split a surrogate pair
		}
		final String message = text.toString().strip();
		return cut && !message.isEmpty() ? message + CUT_MARK : message;
	}

	/**
	 * The status of a multipart completion that the target answered 2xx with an S3 {@code <Error>}
	 * document, as S3 may once it has sent the status line, or {@code null} for any other response.
	 * Only a successful completion's buffered body is read, and only its first {@link
	 * #COMPLETION_ERROR_SCAN_BYTES} bytes, allocating only an error document's code: leading whitespace
	 * (S3 sends it to keep a slow completion's connection open), one optional XML declaration, then the
	 * root element. A
	 * transient code, or one that cannot be read within the bound, gives {@code RESP_FAIL_SVC}, which
	 * {@code load-op-retry} retries as a whole upload; any other code gives {@code RESP_FAIL_CLIENT}.
	 * An empty or whitespace-only body still counts as success: the check is negative. The code is
	 * logged through {@code log}, once per code for the driver's step; a {@code null} log logs nothing.
	 */
	static Operation.Status completionFailureStatus(
					final CompositeDataOperation<?> op, final ByteBuf content, final CompletionErrorCodeLog log) {
		if (op.status() != Operation.Status.SUCC
						|| !OpType.CREATE.equals(op.type())
						|| op.get(S3Api.KEY_MPU_ABORT) != null) {
			return null;
		}
		return errorDocumentStatus(op, content, log);
	}

	/**
	 * The status of a copy that the target answered 2xx with an S3 {@code <Error>} document, as S3 may
	 * once it has sent the status line, or {@code null} for any other response: the scan, statuses and
	 * once-per-code log of {@link #completionFailureStatus}, on the first {@link
	 * #COMPLETION_ERROR_SCAN_BYTES} bytes of a successful copy's body. A {@code <CopyObjectResult>} body,
	 * or an empty one, stays a success.
	 */
	static Operation.Status copyFailureStatus(
					final Operation<?> op, final ByteBuf content, final CompletionErrorCodeLog log) {
		if (op.status() != Operation.Status.SUCC || !OpType.CREATE.equals(op.type()) || !isCopy(op)) {
			return null;
		}
		return errorDocumentStatus(op, content, log);
	}

	/**
	 * The status a 2xx body that begins with an S3 {@code <Error>} root calls for, or {@code null} for
	 * any other body; see {@link #completionFailureStatus}.
	 */
	private static Operation.Status errorDocumentStatus(
					final Operation<?> op, final ByteBuf content, final CompletionErrorCodeLog log) {
		final int start = content.readerIndex();
		final int end = Math.min(content.writerIndex(), start + COMPLETION_ERROR_SCAN_BYTES);
		int i = skipXmlWhitespace(content, start, end);
		if (startsWith(content, i, end, XML_DECLARATION_START)) {
			final int declarationEnd = indexOf(content, i + XML_DECLARATION_START.length, end, XML_DECLARATION_END);
			if (declarationEnd < 0) {
				return null;
			}
			i = skipXmlWhitespace(content, declarationEnd + XML_DECLARATION_END.length, end);
		}
		if (!startsWith(content, i, end, ERROR_ROOT_START)) {
			return null;
		}
		final int afterName = i + ERROR_ROOT_START.length;
		if (afterName >= end) {
			return null;
		}
		final byte next = content.getByte(afterName);
		if (next != '>' && next != '/' && !isXmlWhitespace(next)) {
			return null; // another root element whose name starts with "Error"
		}
		return completionErrorCodeStatus(op, errorCode(content, afterName, end), log);
	}

	/** The text of the first {@code <Code>} element in {@code [from, end)}, or {@code null} if it is not all there. */
	private static String errorCode(final ByteBuf content, final int from, final int end) {
		final int codeElement = indexOf(content, from, end, CODE_START);
		if (codeElement < 0) {
			return null;
		}
		final int valueStart = skipXmlWhitespace(content, codeElement + CODE_START.length, end);
		final int valueEnd = content.indexOf(valueStart, end, (byte) '<');
		if (valueEnd < 0) {
			return null;
		}
		int trimmedEnd = valueEnd;
		while (trimmedEnd > valueStart && isXmlWhitespace(content.getByte(trimmedEnd - 1))) {
			trimmedEnd--;
		}
		return trimmedEnd > valueStart ? content.toString(valueStart, trimmedEnd - valueStart, UTF_8) : null;
	}

	private static Operation.Status completionErrorCodeStatus(
					final Operation<?> op, final String code, final CompletionErrorCodeLog log) {
		final Operation.Status status = code == null || TRANSIENT_COMPLETION_ERROR_CODES.contains(code)
						? Operation.Status.RESP_FAIL_SVC
						: Operation.Status.RESP_FAIL_CLIENT;
		if (log != null) {
			log.log(op, loggableErrorCode(code), status);
		}
		return status;
	}

	/**
	 * The code as it is logged: a plain S3 code name of at most {@link #MAX_LOGGED_ERROR_CODE_LENGTH}
	 * letters, digits, dots, dashes and underscores; {@link #MISSING_ERROR_CODE} for no code; or else
	 * {@link #UNREADABLE_ERROR_CODE}, so the target's text cannot forge log lines and junk codes share
	 * one log slot. A missing code and a junk code map to different statuses, so they keep separate
	 * slots. Only the log uses it.
	 */
	static String loggableErrorCode(final String code) {
		if (code == null || code.isEmpty()) {
			return MISSING_ERROR_CODE;
		}
		if (code.length() > MAX_LOGGED_ERROR_CODE_LENGTH) {
			return UNREADABLE_ERROR_CODE;
		}
		for (int i = 0; i < code.length(); i++) {
			final char c = code.charAt(i);
			if (!((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
							|| c == '.' || c == '_' || c == '-')) {
				return UNREADABLE_ERROR_CODE;
			}
		}
		return code;
	}

	/**
	 * The completion error codes, or with {@link #forCopies()} the copy error codes, one driver has
	 * logged: each code once, and at most {@link #MAX_LOGGED_COMPLETION_ERROR_CODES} codes. A driver
	 * serves one step, and each step has its own {@code errors.log}, so every step's log names the codes
	 * its uploads, or its copies, failed with.
	 */
	static final class CompletionErrorCodeLog {

		private static final String COMPLETION_FORMAT = "{}: multipart completion answered 2xx with S3 error code {}; the upload counts as {} and is aborted"
						+ " (logged once per code{})";
		private static final String COPY_FORMAT = "{}: copy answered 2xx with S3 error code {}; the copy counts as {} (logged once per code{})";

		private final Map<String, Boolean> codes = new ConcurrentHashMap<>();
		private final String format;

		CompletionErrorCodeLog() {
			this(COMPLETION_FORMAT);
		}

		private CompletionErrorCodeLog(final String format) {
			this.format = format;
		}

		/** A log of the codes of copies answered 2xx with an S3 error document. */
		static CompletionErrorCodeLog forCopies() {
			return new CompletionErrorCodeLog(COPY_FORMAT);
		}

		void log(final Operation<?> op, final String code, final Operation.Status status) {
			if (codes.size() >= MAX_LOGGED_COMPLETION_ERROR_CODES || codes.putIfAbsent(code, Boolean.TRUE) != null) {
				return;
			}
			final boolean last = codes.size() >= MAX_LOGGED_COMPLETION_ERROR_CODES;
			Loggers.ERR.warn(format, op.item().name(), code, status, last ? "; further codes are not logged" : "");
		}
	}

	private static int skipXmlWhitespace(final ByteBuf content, final int from, final int end) {
		int i = from;
		while (i < end && isXmlWhitespace(content.getByte(i))) {
			i++;
		}
		return i;
	}

	private static boolean isXmlWhitespace(final byte b) {
		return b == ' ' || b == '\n' || b == '\r' || b == '\t';
	}

	private static boolean startsWith(final ByteBuf content, final int from, final int end, final byte[] prefix) {
		if (end - from < prefix.length) {
			return false;
		}
		for (int k = 0; k < prefix.length; k++) {
			if (content.getByte(from + k) != prefix[k]) {
				return false;
			}
		}
		return true;
	}

	private static int indexOf(final ByteBuf content, final int from, final int end, final byte[] needle) {
		final int lastStart = end - needle.length;
		int i = from;
		while (i <= lastStart) {
			final int candidate = content.indexOf(i, lastStart + 1, needle[0]);
			if (candidate < 0) {
				return -1;
			}
			if (startsWith(content, candidate, end, needle)) {
				return candidate;
			}
			i = candidate + 1;
		}
		return -1;
	}

	private static void finishDeleteResponse(
					final Channel channel, final DeleteRequestOperation operation) {
		if (operation.status() != Operation.Status.SUCC) {
			discardDeleteResponse(channel);
			operation.completeDelete(DeleteTransportResult.failure(
							operation.status(), S3StorageDriver.DELETE_FAILURE_MESSAGE));
			return;
		}
		if (operation.deleteRequest().targets().size() == 1) {
			discardDeleteResponse(channel);
			operation.completeDelete(DeleteTransportResult.success(operation.deleteRequest().targets()));
			return;
		}
		final DeleteResponseBuffer state = channel.attr(DELETE_RESPONSE_ATTR_KEY).getAndSet(null);
		if (state == null || state.overflow || state.content == null || !state.content.isReadable()) {
			logDeleteResponseDiagnostic(
							state != null && state.overflow
											? DeleteResponseDiagnosticClass.BODY_LIMIT
											: DeleteResponseDiagnosticClass.EMPTY_BODY,
							DeleteResponseStructuralContext.RESPONSE_BUFFER);
			if (state != null) {
				state.close();
			}
			operation.completeDelete(null);
			return;
		}
		final DeleteTransportResult result;
		try {
			result = parseDeleteResponse(new ByteBufInputStream(state.content.duplicate()));
		} finally {
			state.close();
		}
		operation.completeDelete(result);
	}

	private static DeleteTransportResult parseDeleteResponse(final InputStream input) {
		final var xmlHandler = new DeleteObjectsXmlHandler();
		try (input) {
			S3XmlParser.parse(input, xmlHandler);
			return new DeleteTransportResult(xmlHandler.results(), null, null);
		} catch (final DeleteObjectsXmlHandler.ParseFailure failure) {
			logDeleteResponseDiagnostic(
							DeleteResponseDiagnosticClass.valueOf(failure.failureClass().name()),
							failure.structuralContext());
			return null;
		} catch (final SAXException ignored) {
			logDeleteResponseDiagnostic(
							DeleteResponseDiagnosticClass.MALFORMED_XML,
							DeleteResponseStructuralContext.DOCUMENT);
			return null;
		} catch (final ParserConfigurationException ignored) {
			logDeleteResponseDiagnostic(
							DeleteResponseDiagnosticClass.PARSER_CONFIGURATION,
							DeleteResponseStructuralContext.XML_PARSER);
			return null;
		} catch (final IOException ignored) {
			logDeleteResponseDiagnostic(
							DeleteResponseDiagnosticClass.INPUT_IO,
							DeleteResponseStructuralContext.RESPONSE_STREAM);
			// The shared reconciler turns an absent neutral result into one conservative protocol failure.
			return null;
		}
	}

	/**
	 * Response parsing is a request-frequency path. Emit at most one DEBUG diagnostic for each
	 * fixed failure class during the process lifetime, and log only enum-backed structural context.
	 */
	// Ordinals index a process-local array sized from this same enum; never persisted or exposed.
	@SuppressWarnings("EnumOrdinal")
	private static void logDeleteResponseDiagnostic(
					final DeleteResponseDiagnosticClass failureClass,
					final Enum<?> structuralContext) {
		if (Loggers.MSG.isDebugEnabled()
						&& DELETE_RESPONSE_DIAGNOSTICS.compareAndSet(failureClass.ordinal(), 0, 1)) {
			Loggers.MSG.debug(
							"S3 multi-delete response rejected: failure_class={}, structural_context={}, emission_policy=once-per-process-per-failure-class",
							failureClass,
							structuralContext);
		}
	}

	static void discardDeleteResponse(final Channel channel) {
		if (channel == null) {
			return;
		}
		final DeleteResponseBuffer state = channel.attr(DELETE_RESPONSE_ATTR_KEY).getAndSet(null);
		if (state != null) {
			state.close();
		}
	}

	private void finishListResponse(final Channel channel, final ListOperation<?> op) {
		final ListResponseSpool spool = channel.attr(LIST_CONTENT_ATTR_KEY).getAndSet(null);
		if (op.status() != Operation.Status.SUCC) {
			if (spool != null) {
				try {
					spool.close();
				} catch (final IOException e) {
					throw recordListFailure(op, "failed to clean up LIST response spool", e);
				}
			}
			return;
		}
		if (spool == null || spool.size() == 0) {
			throw recordListFailure(op, "successful LIST response contained no XML document", null);
		}
		IntegrityTerminalException failure = null;
		try {
			parseIntegrityListResponse(spool.openInput(), op);
		} catch (final IntegrityTerminalException e) {
			failure = e;
		} catch (final IOException e) {
			failure = recordListFailure(op, "failed to open LIST response spool", e);
		}
		try {
			spool.close();
		} catch (final IOException e) {
			if (failure == null) {
				failure = recordListFailure(op, "failed to clean up LIST response spool", e);
			} else {
				failure.addSuppressed(e);
			}
		}
		if (failure != null) {
			throw failure;
		}
	}

	private boolean integrityListDiscovery() {
		return s3Driver != null && s3Driver.integrityMetadataEnabledForResponse();
	}

	private void finishOrdinaryListResponse(final Channel channel, final ListOperation<?> op) {
		final ByteBuf content = channel.attr(CONTENT_ATTR_KEY).get();
		if (content == null || !content.isReadable()) {
			return;
		}
		if (op.status() == Operation.Status.SUCC) {
			if (Loggers.MSG.isTraceEnabled()) {
				Loggers.MSG.trace("LIST raw response={}", content.toString(UTF_8));
			}
			try (final var contentStream = new ByteBufInputStream(content.duplicate())) {
				parseListDocument(contentStream, op);
			} catch (final Exception e) {
				LogUtil.exception(Level.WARN, e, "Failed to parse LIST response");
			}
		}
		content.clear();
	}

	private void parseIntegrityListResponse(final InputStream contentStream, final ListOperation<?> op) {
		try (contentStream) {
			parseListDocument(contentStream, op);
		} catch (final Exception e) {
			throw recordListFailure(op, "failed to parse LIST response", e);
		}
	}

	private void parseListDocument(final InputStream contentStream, final ListOperation<?> op)
					throws Exception {
		final var options = op.options();
		final var handler = new ListObjectsXmlHandler(
						op, options.includeVersions(), options.fetchMetadata());
		S3XmlParser.parse(contentStream, handler);
		final var driverId = driver != null ? driver.toString() : "s3";
		Loggers.MSG.trace(
						"{}: parsed LIST page objects={} bytes={} truncated={} token={}",
						driverId,
						op.objectsListed(),
						op.bytesListed(),
						op.truncated(),
						op.continuationToken());
	}

	private IntegrityTerminalException recordListFailure(
					final ListOperation<?> op, final String message, final Throwable cause) {
		op.status(Operation.Status.RESP_FAIL_CLIENT);
		final var failure = new IntegrityTerminalException(
						IntegrityTerminalException.Category.INPUT, message, cause);
		if (s3Driver != null) {
			s3Driver.recordTerminalResponseFailure(failure);
		}
		return failure;
	}
}
