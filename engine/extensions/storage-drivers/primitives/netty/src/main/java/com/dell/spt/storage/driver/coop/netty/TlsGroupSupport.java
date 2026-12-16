package com.dell.spt.storage.driver.coop.netty;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;

/**
 * Post-quantum TLS group names and the groups a client {@link SSLEngine} offers in its ClientHello.
 *
 * <p>JDK-only, with no Bouncy Castle linkage. Neither SunJSSE nor BCJSSE fails {@code setNamedGroups} for
 * a group it cannot offer, so the ClientHello is the only reliable record of what a stack sends.
 */
final class TlsGroupSupport {

	private static final Set<String> PQC_GROUP_NAMES = Set.of(
					"x25519mlkem768", "secp256r1mlkem768", "secp384r1mlkem1024", "mlkem512", "mlkem768", "mlkem1024");

	private static final Map<Integer, String> GROUP_NAMES = Map.ofEntries(
					Map.entry(0x0017, "secp256r1"),
					Map.entry(0x0018, "secp384r1"),
					Map.entry(0x0019, "secp521r1"),
					Map.entry(0x001d, "x25519"),
					Map.entry(0x001e, "x448"),
					Map.entry(0x0100, "ffdhe2048"),
					Map.entry(0x0101, "ffdhe3072"),
					Map.entry(0x0102, "ffdhe4096"),
					Map.entry(0x0103, "ffdhe6144"),
					Map.entry(0x0104, "ffdhe8192"),
					Map.entry(0x0200, "MLKEM512"),
					Map.entry(0x0201, "MLKEM768"),
					Map.entry(0x0202, "MLKEM1024"),
					Map.entry(0x11eb, "SecP256r1MLKEM768"),
					Map.entry(0x11ec, "X25519MLKEM768"),
					Map.entry(0x11ed, "SecP384r1MLKEM1024"));

	private static final int RECORD_HANDSHAKE = 22;
	private static final int HANDSHAKE_CLIENT_HELLO = 1;
	private static final int EXTENSION_SUPPORTED_GROUPS = 0x000a;
	private static final int MAX_CLIENT_HELLO_BYTES = 32 * 1024;

	private TlsGroupSupport() {}

	/** Whether {@code name} is one of the six post-quantum groups, ignoring case and surrounding spaces. */
	static boolean isPqcGroup(final String name) {
		return name != null && PQC_GROUP_NAMES.contains(name.trim().toLowerCase(Locale.ROOT));
	}

	static boolean hasPqcGroup(final String[] groups) {
		for (final var group : groups) {
			if (isPqcGroup(group)) {
				return true;
			}
		}
		return false;
	}

	/** The post-quantum groups of {@code groups}, trimmed, in their configured order. */
	static String[] pqcGroups(final String[] groups) {
		return filter(groups, true);
	}

	/** The groups of {@code groups} that are not post-quantum, trimmed, in their configured order. */
	static String[] classicalGroups(final String[] groups) {
		return filter(groups, false);
	}

	/** The IANA name of a TLS named group, or {@code 0x}-prefixed hex for one this class does not name. */
	static String groupName(final int id) {
		final var name = GROUP_NAMES.get(id);
		return name == null ? String.format(Locale.ROOT, "0x%04x", id) : name;
	}

	/**
	 * The group names in the {@code supported_groups} extension of the first ClientHello {@code clientEngine}
	 * writes, in offer order. The caller configures the engine (client mode, protocols, named groups) and must
	 * not use it afterwards; this method closes it.
	 *
	 * @throws SSLException if the engine cannot write a ClientHello
	 */
	static List<String> offeredGroups(final SSLEngine clientEngine) throws SSLException {
		try {
			final var out = ByteBuffer.allocate(MAX_CLIENT_HELLO_BYTES);
			clientEngine.wrap(ByteBuffer.allocate(0), out);
			out.flip();
			final var record = new byte[out.remaining()];
			out.get(record);
			final var names = new ArrayList<String>();
			for (final int id : supportedGroupIds(record)) {
				names.add(groupName(id));
			}
			return names;
		} finally {
			clientEngine.closeOutbound();
		}
	}

	/** Whether {@code offered} (as from {@link #offeredGroups}) holds a post-quantum group. */
	static boolean offersPqcGroup(final List<String> offered) {
		for (final var group : offered) {
			if (isPqcGroup(group)) {
				return true;
			}
		}
		return false;
	}

	/** The group ids of a ClientHello record's {@code supported_groups}; empty when the bytes are not one. */
	static List<Integer> supportedGroupIds(final byte[] record) {
		if (record.length < 9 || u8(record, 0) != RECORD_HANDSHAKE || u8(record, 5) != HANDSHAKE_CLIENT_HELLO) {
			return List.of();
		}
		int pos = 5 + 4 + 2 + 32; // record header, handshake header, legacy_version, random
		if (pos >= record.length) {
			return List.of();
		}
		pos += 1 + u8(record, pos); // legacy_session_id
		if (pos + 2 > record.length) {
			return List.of();
		}
		pos += 2 + u16(record, pos); // cipher_suites
		if (pos >= record.length) {
			return List.of();
		}
		pos += 1 + u8(record, pos); // legacy_compression_methods
		if (pos + 2 > record.length) {
			return List.of();
		}
		final int end = Math.min(record.length, pos + 2 + u16(record, pos));
		pos += 2;
		final var ids = new LinkedHashSet<Integer>();
		while (pos + 4 <= end) {
			final int type = u16(record, pos);
			final int length = u16(record, pos + 2);
			pos += 4;
			if (type == EXTENSION_SUPPORTED_GROUPS && pos + 2 <= end) {
				final int listEnd = Math.min(Math.min(end, pos + length), pos + 2 + u16(record, pos));
				for (int g = pos + 2; g + 2 <= listEnd; g += 2) {
					ids.add(u16(record, g));
				}
			}
			pos += length;
		}
		return List.copyOf(ids);
	}

	private static String[] filter(final String[] groups, final boolean pqc) {
		final var kept = new ArrayList<String>();
		for (final var group : groups) {
			if (group != null && !group.isBlank() && isPqcGroup(group) == pqc) {
				kept.add(group.trim());
			}
		}
		return kept.toArray(new String[0]);
	}

	private static int u8(final byte[] bytes, final int pos) {
		return bytes[pos] & 0xff;
	}

	private static int u16(final byte[] bytes, final int pos) {
		return (u8(bytes, pos) << 8) | u8(bytes, pos + 1);
	}
}
