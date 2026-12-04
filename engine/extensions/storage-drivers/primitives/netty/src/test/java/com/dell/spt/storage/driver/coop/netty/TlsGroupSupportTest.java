package com.dell.spt.storage.driver.coop.netty;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import org.junit.jupiter.api.Test;

class TlsGroupSupportTest {

	private static final int JDK = Runtime.version().feature();

	@Test
	void pqcNamesMatchTheSixGroupsIgnoringCaseAndSpaces() {
		for (final var name : List.of(
						"X25519MLKEM768",
						"SecP256r1MLKEM768",
						"SecP384r1MLKEM1024",
						"MLKEM512",
						"MLKEM768",
						"MLKEM1024",
						"x25519mlkem768",
						"SECP256R1MLKEM768",
						" secp384r1mlkem1024 ",
						"\tmlkem768\n")) {
			assertTrue(TlsGroupSupport.isPqcGroup(name), name);
		}
	}

	@Test
	void classicalNamesAndNearMissesAreNotPqc() {
		for (final var name : List.of(
						"x25519",
						"secp256r1",
						"secp384r1",
						"ffdhe2048",
						"mlkem",
						"x25519mlkem",
						"mlkem2048",
						"X25519MLKEM768x",
						"X25519_MLKEM768",
						"X25519 MLKEM768",
						"",
						"  ")) {
			assertFalse(TlsGroupSupport.isPqcGroup(name), name);
		}
		assertFalse(TlsGroupSupport.isPqcGroup(null));
	}

	@Test
	void hasPqcGroupLooksAtEveryName() {
		assertTrue(TlsGroupSupport.hasPqcGroup(new String[]{"x25519", "secp256r1", "mlkem1024"
		}));
		assertFalse(TlsGroupSupport.hasPqcGroup(new String[]{"x25519", "secp256r1"
		}));
		assertFalse(TlsGroupSupport.hasPqcGroup(new String[]{}));
	}

	@Test
	void pqcAndClassicalGroupsKeepConfiguredOrderAndDropBlanks() {
		final var groups = new String[]{" x25519 ", "MLKEM768", "", "secp256r1", "  ", " X25519MLKEM768", "SecP384r1MLKEM1024"
		};
		assertArrayEquals(
						new String[]{"MLKEM768", "X25519MLKEM768", "SecP384r1MLKEM1024"
						}, TlsGroupSupport.pqcGroups(groups));
		assertArrayEquals(new String[]{"x25519", "secp256r1"
		}, TlsGroupSupport.classicalGroups(groups));
		assertArrayEquals(new String[]{}, TlsGroupSupport.pqcGroups(new String[]{"x25519"
		}));
		assertArrayEquals(new String[]{}, TlsGroupSupport.classicalGroups(new String[]{"mlkem512"
		}));
		assertArrayEquals(new String[]{}, TlsGroupSupport.pqcGroups(new String[]{}));
	}

	@Test
	void groupNameForKnownAndUnknownIds() {
		assertEquals("x25519", TlsGroupSupport.groupName(0x001d));
		assertEquals("secp256r1", TlsGroupSupport.groupName(0x0017));
		assertEquals("X25519MLKEM768", TlsGroupSupport.groupName(0x11ec));
		assertEquals("SecP256r1MLKEM768", TlsGroupSupport.groupName(0x11eb));
		assertEquals("SecP384r1MLKEM1024", TlsGroupSupport.groupName(0x11ed));
		assertEquals("MLKEM768", TlsGroupSupport.groupName(0x0201));
		assertEquals("0x2a2a", TlsGroupSupport.groupName(0x2a2a));
		assertEquals("0x0000", TlsGroupSupport.groupName(0));
		assertEquals("0xfe01", TlsGroupSupport.groupName(0xfe01));
	}

	@Test
	void supportedGroupIdsReadARealClientHello() throws Exception {
		final var record = clientHello("x25519", "secp256r1", "secp384r1");
		assertEquals(List.of(0x001d, 0x0017, 0x0018), TlsGroupSupport.supportedGroupIds(record));
	}

	@Test
	void supportedGroupIdsSurviveTruncatedBytes() throws Exception {
		final var record = clientHello("x25519", "secp256r1", "secp384r1");
		final var full = TlsGroupSupport.supportedGroupIds(record);
		for (int length = 0; length < record.length; length++) {
			final var ids = TlsGroupSupport.supportedGroupIds(Arrays.copyOf(record, length));
			// never throws; whatever it reads is a prefix of the full list
			assertEquals(full.subList(0, ids.size()), ids, "length " + length);
		}
	}

	@Test
	void supportedGroupIdsAreEmptyForOtherBytes() throws Exception {
		assertEquals(List.of(), TlsGroupSupport.supportedGroupIds(new byte[]{}));
		assertEquals(List.of(), TlsGroupSupport.supportedGroupIds(new byte[]{22, 3, 1, 0, 4, 1, 0, 0
		}));
		final var record = clientHello("x25519");
		final var applicationData = record.clone();
		applicationData[0] = 23;
		assertEquals(List.of(), TlsGroupSupport.supportedGroupIds(applicationData));
		final var serverHelloType = record.clone();
		serverHelloType[5] = 2;
		assertEquals(List.of(), TlsGroupSupport.supportedGroupIds(serverHelloType));
		final var http = "GET / HTTP/1.1\r\nHost: x\r\n\r\n".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
		assertEquals(List.of(), TlsGroupSupport.supportedGroupIds(http));
	}

	@Test
	void offeredGroupsOfTheDefaultListFollowTheJdk() throws Exception {
		final var offered = TlsGroupSupport.offeredGroups(sunJsseClient("X25519MLKEM768", "x25519", "secp256r1"));
		if (JDK >= 25) {
			assertEquals(List.of("X25519MLKEM768", "x25519", "secp256r1"), offered);
			assertTrue(TlsGroupSupport.offersPqcGroup(offered));
		} else if (JDK == 21) {
			// SunJSSE 21 drops the hybrid group from setNamedGroups without an error
			assertEquals(List.of("x25519", "secp256r1"), offered);
			assertFalse(TlsGroupSupport.offersPqcGroup(offered));
		}
	}

	@Test
	void offeredGroupsOfAHybridGroupAbsentFromTheDefaultList() throws Exception {
		final var offered = TlsGroupSupport.offeredGroups(sunJsseClient("SecP256r1MLKEM768"));
		if (JDK >= 25) {
			assertEquals(List.of("SecP256r1MLKEM768"), offered);
		} else if (JDK == 21) {
			assertEquals(List.of(), offered);
		}
	}

	@Test
	void offeredGroupsOfPureMlkemAreEmptyOnSunJsse() throws Exception {
		if (JDK == 21 || JDK == 25) {
			assertEquals(List.of(), TlsGroupSupport.offeredGroups(sunJsseClient("mlkem768")));
		}
	}

	@Test
	void offeredGroupsClosesTheEngine() throws Exception {
		final var engine = sunJsseClient("x25519");
		TlsGroupSupport.offeredGroups(engine);
		// closed outbound: the next wraps only flush the close alert, then report CLOSED
		final var out = ByteBuffer.allocate(32 * 1024);
		for (int i = 0; i < 4 && !engine.isOutboundDone(); i++) {
			out.clear();
			engine.wrap(ByteBuffer.allocate(0), out);
		}
		assertTrue(engine.isOutboundDone());
	}

	private static SSLEngine sunJsseClient(final String... groups) throws Exception {
		final var context = SSLContext.getInstance("TLS");
		context.init(null, null, null);
		assertEquals("SunJSSE", context.getProvider().getName());
		final var engine = context.createSSLEngine();
		engine.setUseClientMode(true);
		engine.setEnabledProtocols(new String[]{"TLSv1.3", "TLSv1.2"
		});
		final var parameters = engine.getSSLParameters();
		parameters.setNamedGroups(groups);
		engine.setSSLParameters(parameters);
		return engine;
	}

	private static byte[] clientHello(final String... groups) throws Exception {
		final var engine = sunJsseClient(groups);
		final var out = ByteBuffer.allocate(32 * 1024);
		engine.wrap(ByteBuffer.allocate(0), out);
		engine.closeOutbound();
		out.flip();
		final var record = new byte[out.remaining()];
		out.get(record);
		return record;
	}
}
