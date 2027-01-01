package com.dell.spt.storage.driver.coop.netty.http;

import com.dell.spt.base.item.op.data.DataOperation;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.item.op.deletion.DeleteRequestOperation;
import com.dell.spt.base.item.op.path.PathOperation;
import com.dell.spt.base.item.op.token.TokenOperation;
import com.dell.spt.base.item.Item;
import com.dell.spt.base.item.op.OpType;
import static com.dell.spt.base.item.op.Operation.Status.FAIL_TIMEOUT;
import static com.dell.spt.base.item.op.Operation.Status.FAIL_UNKNOWN;
import static com.dell.spt.base.item.op.Operation.Status.RESP_FAIL_AUTH;
import static com.dell.spt.base.item.op.Operation.Status.RESP_FAIL_CLIENT;
import static com.dell.spt.base.item.op.Operation.Status.RESP_FAIL_NOT_FOUND;
import static com.dell.spt.base.item.op.Operation.Status.RESP_FAIL_SPACE;
import static com.dell.spt.base.item.op.Operation.Status.RESP_FAIL_SVC;
import static com.dell.spt.base.item.op.Operation.Status.SUCC;
import com.dell.spt.base.logging.LogUtil;
import com.dell.spt.base.logging.Loggers;

import com.dell.spt.storage.driver.coop.netty.ResponseHandlerBase;
import static com.dell.spt.storage.driver.coop.netty.data.ResponseContentUtil.verifyChunk;
import static com.dell.spt.storage.driver.coop.netty.data.ResponseContentUtil.verifyFinish;

import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpHeaders;
import io.netty.handler.codec.http.HttpObject;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpStatusClass;
import io.netty.handler.codec.http.LastHttpContent;

import org.apache.logging.log4j.Level;

import java.io.IOException;

/**
Created by kurila on 05.09.16.
*/
public abstract class HttpResponseHandlerBase<I extends Item, O extends Operation<I>>
				extends ResponseHandlerBase<HttpObject, I, O> {

	private final HttpStorageDriverBase<I, O> httpDriver;
	/**
	 * Whether a READ's body size is checked when its response ends: with verification on, unless the
	 * driver reads metadata only (HEAD), whose responses carry no body. One final flag, so with
	 * verification off the end of every response costs one predictable branch.
	 */
	private final boolean verifyReadSize;

	protected HttpResponseHandlerBase(final HttpStorageDriverBase<I, O> driver, final boolean verifyFlag) {
		super(driver, verifyFlag);
		this.httpDriver = driver;
		// some handler tests build a handler without a driver
		this.verifyReadSize = verifyFlag && !(driver != null && driver.readMetadataOnly);
	}

	/**
	 * Whether the current response's failure is logged at WARN rather than DEBUG, decided once by {@link
	 * #handleResponseStatus} for a failed response, so a subclass's log of the same failure follows it. The
	 * handler is one per channel and runs on its event loop, so a plain field serves.
	 */
	protected boolean warnFailure = true;

	protected boolean handleResponseStatus(
					final O op, final HttpStatusClass statusClass, final HttpResponseStatus responseStatus) {
		final Operation.Status operationStatus = responseOperationStatus(statusClass, responseStatus);
		if (!SUCC.equals(operationStatus)) {
			// Only a missing object is ever limited, and only when the driver was asked to (random-item reads).
			warnFailure = operationStatus != RESP_FAIL_NOT_FOUND
							|| httpDriver == null
							|| httpDriver.claimMissingObjectWarning();
			if (warnFailure) {
				Loggers.ERR.warn("{}: {}", op.toString(), responseStatus.toString());
			} else {
				Loggers.ERR.debug("{}: {}", op.toString(), responseStatus.toString());
			}
		}
		op.status(operationStatus);
		return SUCC.equals(operationStatus);
	}

	/** Maps one HTTP response to its operation status without logging or mutating the operation. */
	protected static Operation.Status responseOperationStatus(
					final HttpStatusClass statusClass, final HttpResponseStatus responseStatus) {
		return switch (statusClass) {
		case INFORMATIONAL, REDIRECTION -> RESP_FAIL_CLIENT;
		case SUCCESS -> SUCC;
		case CLIENT_ERROR -> {
			if (HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE.equals(responseStatus)
							|| HttpResponseStatus.REQUEST_URI_TOO_LONG.equals(responseStatus)) {
				yield RESP_FAIL_SVC;
			}
			if (HttpResponseStatus.UNAUTHORIZED.equals(responseStatus)
							|| HttpResponseStatus.FORBIDDEN.equals(responseStatus)) {
				yield RESP_FAIL_AUTH;
			}
			if (HttpResponseStatus.NOT_FOUND.equals(responseStatus)) {
				yield RESP_FAIL_NOT_FOUND;
			}
			yield RESP_FAIL_CLIENT;
		}
		case SERVER_ERROR -> {
			if (HttpResponseStatus.GATEWAY_TIMEOUT.equals(responseStatus)) {
				yield FAIL_TIMEOUT;
			}
			if (HttpResponseStatus.INSUFFICIENT_STORAGE.equals(responseStatus)) {
				yield RESP_FAIL_SPACE;
			}
			yield RESP_FAIL_SVC;
		}
		case UNKNOWN -> FAIL_UNKNOWN;
		};
	}

	protected abstract void handleResponseHeaders(final Channel channel, final O op, final HttpHeaders respHeaders);

	private void startDataResponse(final Operation<?> op, final Runnable startDataResponseAction) {
		try {
			startDataResponseAction.run();
		} catch (final IllegalStateException e) {
			LogUtil.exception(Level.DEBUG, e, "{}", op.toString());
		}
	}

	protected void handleResponseContentChunk(final Channel channel, final O op, final ByteBuf contentChunk)
					throws IOException {
		if (OpType.READ.equals(op.type())) {
			if (op instanceof DataOperation dataOp) {
				final long countBytesDone = dataOp.countBytesDone();
				final int chunkSize = contentChunk.readableBytes();
				if (chunkSize > 0) {
					if (dataOp.respDataTimeStart() == 0) { // if not set yet - 1st non-empty chunk
						startDataResponse(dataOp, dataOp::startDataResponse);
					}
					if (verifyFlag) {
						// Only a 2xx body is item data. A refused response keeps the status of its
						// status line and counts no bytes: a range retry reuses the count, so a
						// counted error body would fail the retried range's size check. A 2xx body
						// that already failed verification skips its later chunks.
						if (SUCC.equals(op.status())) {
							verifyChunk(dataOp, countBytesDone, contentChunk, chunkSize);
						}
					} else {
						dataOp.countBytesDone(countBytesDone + chunkSize);
					}
				}
			} else if (op instanceof PathOperation pathOp) {
				final long countBytesDone = pathOp.countBytesDone();
				final int chunkSize = contentChunk.readableBytes();
				if (chunkSize > 0) {
					if (pathOp.respDataTimeStart() == 0) { // if not set yet - 1st non-empty chunk
						startDataResponse(pathOp, pathOp::startDataResponse);
					}
					pathOp.countBytesDone(countBytesDone + chunkSize);
				}
			} else if (op instanceof TokenOperation tokenOp) {
				final long countBytesDone = tokenOp.countBytesDone();
				final int chunkSize = contentChunk.readableBytes();
				if (chunkSize > 0) {
					if (tokenOp.respDataTimeStart() == 0) { // if not set yet - 1st non-empty chunk
						startDataResponse(tokenOp, tokenOp::startDataResponse);
					}
					tokenOp.countBytesDone(countBytesDone + chunkSize);
				}
			} else {
				throw new AssertionError("Not implemented yet");
			}
		}
	}

	protected void handleResponseContentFinish(final Channel channel, final O op) {
		if (verifyReadSize) {
			verifyReadSize(op);
		}
		driver.complete(channel, op);
	}

	/**
	 * Fails a verified READ whose body ended short of, or past, the size it asked for. A refused or
	 * already failed READ keeps its status, and a body the driver receives outside HTTP is checked by
	 * that driver's transport.
	 */
	private void verifyReadSize(final O op) {
		// No null check on the driver: complete() runs on it next, so a response cannot end without one.
		if (op instanceof DataOperation<?> dataOp && OpType.READ.equals(op.type()) && SUCC.equals(op.status())
						&& !httpDriver.observesReadBodyOutOfBand(op)) {
			verifyFinish(dataOp);
		}
	}

	@Override
	protected final void handle(final Channel channel, final O op, final HttpObject msg)
					throws IOException {

		if (msg instanceof HttpResponse) {
			try {
				if (!(op instanceof DeleteRequestOperation)) {
					op.startResponse();
				}
			} catch (final IllegalStateException e) {
				LogUtil.exception(Level.DEBUG, e, "{}", op.toString());
			}
			final HttpResponse httpResponse = (HttpResponse) msg;
			if (Loggers.MSG.isTraceEnabled()) {
				Loggers.MSG.trace("{} <<<< {}", op.hashCode(), httpResponse.status());
			}
			final HttpResponseStatus httpResponseStatus = httpResponse.status();
			handleResponseStatus(op, httpResponseStatus.codeClass(), httpResponseStatus);
			handleResponseHeaders(channel, op, httpResponse.headers());
			if (msg instanceof FullHttpResponse) {
				final ByteBuf fullRespContent = ((FullHttpResponse) msg).content();
				handleResponseContentChunk(channel, op, fullRespContent);
			}
		}

		if (msg instanceof HttpContent) {
			if (!(msg instanceof FullHttpResponse)) {
				handleResponseContentChunk(channel, op, ((HttpContent) msg).content());
			}
			if (msg instanceof LastHttpContent) {
				handleResponseContentFinish(channel, op);
			}
		}
	}
}
