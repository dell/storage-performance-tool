package com.dell.spt.storage.driver.coop.aws.s3;

import org.slf4j.Logger;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.awscore.exception.AwsServiceException;

/**
 * Logs a request the target refused with a status that is not 2xx to the step's {@code errors.log},
 * as the Netty {@code s3} driver logs a failed response: a WARN status line, {@code <op>: <code>
 * <reason phrase>}, then a WARN line {@code <op>: S3 error code <code>, message: <message>} when
 * the client read an S3 error code or message from the response. The code and the message follow the Netty driver's rules: a code that is
 * not a plain S3 code name is logged {@value #UNREADABLE_ERROR_CODE}, a message is cut to {@value
 * #MAX_LOGGED_ERROR_MESSAGE_LENGTH} characters with its control, line separator and format
 * characters made spaces, and either one absent is logged {@value #MISSING_ERROR_CODE}. The driver
 * does not depend on the Netty driver, so these rules are a copy of {@code S3ResponseHandler}'s.
 *
 * <p>The errors log's WARN budget bounds how many such lines a step writes; there is no limiter here.
 */
final class S3AwsRefusedResponseLog {

	static final String MISSING_ERROR_CODE = "(missing)";
	static final String UNREADABLE_ERROR_CODE = "(unreadable)";
	static final int MAX_LOGGED_ERROR_CODE_LENGTH = 64;
	static final int MAX_LOGGED_ERROR_MESSAGE_LENGTH = 256;
	static final String CUT_MARK = "...";

	private S3AwsRefusedResponseLog() {}

	/**
	 * Logs {@code failure} to {@code errLog} if it is a response from the target with a status that
	 * is not 2xx; a 2xx error body and a failure without a status log nothing. With {@code
	 * statusOnly}, for a HEAD, whose answer has no body, only the status line is logged: the client
	 * makes up an error code for a HEAD it was refused (such as {@code NoSuchKey} for a 404), which
	 * the Netty driver, reading the empty body, does not log.
	 *
	 * @return whether it was logged
	 */
	static boolean log(final Logger errLog, final Object op, final Throwable failure, final boolean statusOnly) {
		if (!(failure instanceof AwsServiceException refusal)) {
			return false;
		}
		final int status = refusal.statusCode();
		if (status <= 0 || (status >= 200 && status < 300)) {
			return false;
		}
		errLog.warn("{}: {}", op, statusLine(refusal));
		final AwsErrorDetails details = refusal.awsErrorDetails();
		if (!statusOnly && hasBody(details)) {
			errLog.warn(
							"{}: S3 error code {}, message: {}",
							op, loggableErrorCode(details.errorCode()), loggableMessage(details.errorMessage()));
		}
		return true;
	}

	/**
	 * Whether the client read an S3 error code or message from the response. The CRT client keeps
	 * no raw body, so a response without a body and one whose body is not an S3 error document
	 * look alike here: neither logs the second line.
	 */
	private static boolean hasBody(final AwsErrorDetails details) {
		return details != null && ((details.errorCode() != null && !details.errorCode().isEmpty())
						|| (details.errorMessage() != null && !details.errorMessage().isEmpty()));
	}

	/**
	 * The status code and its reason phrase, as Netty's {@code HttpResponseStatus.toString()} gives
	 * them: the response's own status text when the client has it, else the standard phrase, else
	 * the status class's phrase and the code in parentheses.
	 */
	static String statusLine(final AwsServiceException refusal) {
		final int status = refusal.statusCode();
		final AwsErrorDetails details = refusal.awsErrorDetails();
		if (details != null && details.sdkHttpResponse() != null) {
			final String text = details.sdkHttpResponse().statusText()
							.map(S3AwsRefusedResponseLog::loggableText).orElse("");
			if (!text.isEmpty()) {
				return status + " " + text;
			}
		}
		return status + " " + reasonPhrase(status);
	}

	/** Netty's {@code HttpResponseStatus} reason phrases, and its default for any other code. */
	private static String reasonPhrase(final int status) {
		return switch (status) {
		case 100 -> "Continue";
		case 101 -> "Switching Protocols";
		case 102 -> "Processing";
		case 103 -> "Early Hints";
		case 300 -> "Multiple Choices";
		case 301 -> "Moved Permanently";
		case 302 -> "Found";
		case 303 -> "See Other";
		case 304 -> "Not Modified";
		case 305 -> "Use Proxy";
		case 307 -> "Temporary Redirect";
		case 308 -> "Permanent Redirect";
		case 400 -> "Bad Request";
		case 401 -> "Unauthorized";
		case 402 -> "Payment Required";
		case 403 -> "Forbidden";
		case 404 -> "Not Found";
		case 405 -> "Method Not Allowed";
		case 406 -> "Not Acceptable";
		case 407 -> "Proxy Authentication Required";
		case 408 -> "Request Timeout";
		case 409 -> "Conflict";
		case 410 -> "Gone";
		case 411 -> "Length Required";
		case 412 -> "Precondition Failed";
		case 413 -> "Request Entity Too Large";
		case 414 -> "Request-URI Too Long";
		case 415 -> "Unsupported Media Type";
		case 416 -> "Requested Range Not Satisfiable";
		case 417 -> "Expectation Failed";
		case 421 -> "Misdirected Request";
		case 422 -> "Unprocessable Entity";
		case 423 -> "Locked";
		case 424 -> "Failed Dependency";
		case 425 -> "Unordered Collection";
		case 426 -> "Upgrade Required";
		case 428 -> "Precondition Required";
		case 429 -> "Too Many Requests";
		case 431 -> "Request Header Fields Too Large";
		case 500 -> "Internal Server Error";
		case 501 -> "Not Implemented";
		case 502 -> "Bad Gateway";
		case 503 -> "Service Unavailable";
		case 504 -> "Gateway Timeout";
		case 505 -> "HTTP Version Not Supported";
		case 506 -> "Variant Also Negotiates";
		case 507 -> "Insufficient Storage";
		case 510 -> "Not Extended";
		case 511 -> "Network Authentication Required";
		default -> statusClassPhrase(status) + " (" + status + ")";
		};
	}

	private static String statusClassPhrase(final int status) {
		return switch (status / 100) {
		case 1 -> "Informational";
		case 2 -> "Success";
		case 3 -> "Redirection";
		case 4 -> "Client Error";
		case 5 -> "Server Error";
		default -> "Unknown Status";
		};
	}

	/**
	 * The code as it is logged: a plain S3 code name of at most {@link #MAX_LOGGED_ERROR_CODE_LENGTH}
	 * letters, digits, dots, dashes and underscores; {@link #MISSING_ERROR_CODE} for no code; or else
	 * {@link #UNREADABLE_ERROR_CODE}, so the target's text cannot forge log lines. XML whitespace
	 * around the code is dropped first, as the Netty driver drops it when it reads the code.
	 */
	static String loggableErrorCode(final String raw) {
		final String code = raw == null ? null : stripXmlWhitespace(raw);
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

	/** {@code text} without the XML whitespace (space, tab, carriage return, line feed) at either end. */
	private static String stripXmlWhitespace(final String text) {
		int start = 0;
		int end = text.length();
		while (start < end && isXmlWhitespace(text.charAt(start))) {
			start++;
		}
		while (end > start && isXmlWhitespace(text.charAt(end - 1))) {
			end--;
		}
		return text.substring(start, end);
	}

	private static boolean isXmlWhitespace(final char c) {
		return c == ' ' || c == '\t' || c == '\r' || c == '\n';
	}

	/** The message as it is logged, by {@link #loggableText}, or {@link #MISSING_ERROR_CODE} when nothing is left. */
	static String loggableMessage(final String message) {
		if (message == null) {
			return MISSING_ERROR_CODE;
		}
		final String text = loggableText(message);
		return text.isEmpty() ? MISSING_ERROR_CODE : text;
	}

	/**
	 * Target-sent {@code raw} text made safe for one log line: cut to {@link
	 * #MAX_LOGGED_ERROR_MESSAGE_LENGTH} characters, every control, line separator and format character
	 * made a space, and stripped. It ends with {@value #CUT_MARK} when it was cut, and is empty when
	 * nothing but spaces is left.
	 */
	private static String loggableText(final String raw) {
		final var text = new StringBuilder(Math.min(raw.length(), MAX_LOGGED_ERROR_MESSAGE_LENGTH) + CUT_MARK.length());
		for (int i = 0; i < raw.length() && text.length() < MAX_LOGGED_ERROR_MESSAGE_LENGTH; i++) {
			final char c = raw.charAt(i);
			text.append(Character.isISOControl(c) || c == '\u2028' || c == '\u2029'
							|| Character.getType(c) == Character.FORMAT ? ' ' : c);
		}
		final boolean cut = text.length() < raw.length();
		if (cut && text.length() > 0 && Character.isHighSurrogate(text.charAt(text.length() - 1))) {
			text.setLength(text.length() - 1); // the cut split a surrogate pair
		}
		final String message = text.toString().strip();
		return cut && !message.isEmpty() ? message + CUT_MARK : message;
	}
}
