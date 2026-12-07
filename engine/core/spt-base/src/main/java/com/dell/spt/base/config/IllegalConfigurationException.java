package com.dell.spt.base.config;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

/**
 * A configuration the engine refuses.
 *
 * <p>Its message is for the engine log and may quote a configured value, such as an endpoint, a
 * path or a native cause. A refusal made with {@link #publicFailure(String, String, Throwable)}
 * also carries a {@linkplain #publicMessage() public message}: setting keys, allowed values and,
 * at most, a refused value from a fixed set or a number; never a host, an endpoint, a credential,
 * a path, a native cause or TLS stack text. A step that fails to start on such a refusal shows that
 * message in {@code /status}, the CLI and the run metadata; any other refusal keeps a generic
 * message there.
 */
public class IllegalConfigurationException
				extends IllegalStateException {

	// The default value of the class before it had a field, so that nodes of the release before still
	// read it over RMI, without the public message
	private static final long serialVersionUID = -2398217917637061225L;

	private final String publicMessage;

	public IllegalConfigurationException() {
		super();
		this.publicMessage = null;
	}

	public IllegalConfigurationException(final String msg) {
		super(msg);
		this.publicMessage = null;
	}

	public IllegalConfigurationException(final Throwable cause) {
		super(cause);
		this.publicMessage = null;
	}

	public IllegalConfigurationException(final String msg, final Throwable cause) {
		super(msg, cause);
		this.publicMessage = null;
	}

	/**
	 * @param msg the message for the engine log
	 * @param publicMessage the vetted message {@code /status} may show, or {@code null}
	 * @param cause the cause, for the engine log, or {@code null}
	 */
	protected IllegalConfigurationException(final String msg, final String publicMessage, final Throwable cause) {
		super(msg, cause);
		this.publicMessage = publicMessage;
	}

	/**
	 * A refusal whose message is also its public message; give it only a message made of setting
	 * keys, allowed values and a refused value from a fixed set or a number.
	 */
	public static IllegalConfigurationException publicFailure(final String message) {
		return new IllegalConfigurationException(message, message, null);
	}

	/**
	 * A refusal with a separate public message: the log message may quote what the public one must
	 * not, such as a configured endpoint or a native cause.
	 *
	 * @param logMessage the message for the engine log
	 * @param publicMessage the vetted message {@code /status} may show
	 * @param cause the cause, for the engine log only, or {@code null}
	 */
	public static IllegalConfigurationException publicFailure(
					final String logMessage, final String publicMessage, final Throwable cause) {
		return new IllegalConfigurationException(logMessage, publicMessage, cause);
	}

	/** The vetted public message, or {@code null} when this refusal's message was not vetted. */
	public String publicMessage() {
		return publicMessage;
	}

	/**
	 * The first refusal in {@code failure}'s chain of causes, {@code failure} included, with a public
	 * message that is not blank, or {@code null} when there is none.
	 */
	public static IllegalConfigurationException findPublic(final Throwable failure) {
		final Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
		for (var cause = failure; cause != null && visited.add(cause); cause = cause.getCause()) {
			if (cause instanceof IllegalConfigurationException refusal
							&& refusal.publicMessage() != null
							&& !refusal.publicMessage().isBlank()) {
				return refusal;
			}
		}
		return null;
	}
}
