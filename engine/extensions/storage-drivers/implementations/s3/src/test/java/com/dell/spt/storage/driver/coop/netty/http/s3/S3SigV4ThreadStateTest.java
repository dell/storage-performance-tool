package com.dell.spt.storage.driver.coop.netty.http.s3;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dell.spt.base.env.DateUtil;
import com.dell.spt.base.item.Item;
import com.dell.spt.base.item.op.Operation;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaders;
import io.netty.handler.codec.http.HttpMethod;
import java.security.InvalidKeyException;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;

/**
 * A signing thread keeps one HMAC keyed with the signing key it last used, and the {@code x-amz-date}
 * of the second it last signed in. Both must give exactly what a fresh HMAC and a fresh format give.
 */
class S3SigV4ThreadStateTest {

	private static byte[] freshHmac(final String data, final byte[] key) throws Exception {
		final var mac = Mac.getInstance(S3Api.SIGN_V4_METHOD);
		mac.init(new SecretKeySpec(key, "RawBytes"));
		return mac.doFinal(data.getBytes(UTF_8));
	}

	@Test
	void repeatedSignaturesWithOneKeyMatchAFreshHmac() throws Exception {
		final var state = new S3StorageDriver.SigV4ThreadState();
		final var key = "signing-key-of-one-date".getBytes(UTF_8);
		for (int i = 0; i < 3; i++) {
			final var data = "string-to-sign-" + i;
			assertArrayEquals(freshHmac(data, key), state.sign(data, key));
		}
	}

	@Test
	void oneHmacServesEverySignatureOfAThread() throws Exception {
		final var state = new S3StorageDriver.SigV4ThreadState();
		state.sign("first", "first-key".getBytes(UTF_8));
		final var mac = state.mac;
		state.sign("second", "first-key".getBytes(UTF_8));
		state.sign("third", "second-key".getBytes(UTF_8));
		assertSame(mac, state.mac);
	}

	/** Requests are signed and dated by the thread's state, not by a new HMAC and format each. */
	@Test
	void requestsAreSignedAndDatedByTheThreadsState() throws Exception {
		final var dates = new ArrayList<String>();
		final var signatures = new ArrayList<String>();
		final var state = new S3StorageDriver.SigV4ThreadState() {
			@Override
			byte[] sign(final String data, final byte[] key) throws NoSuchAlgorithmException, InvalidKeyException {
				final var signature = super.sign(data, key);
				try {
					assertArrayEquals(freshHmac(data, key), signature);
				} catch (final Exception e) {
					throw new AssertionError(e);
				}
				signatures.add(HexFormat.of().formatHex(signature));
				return signature;
			}

			@Override
			String amazonDate(final Instant now) {
				final var date = super.amazonDate(now);
				dates.add(date);
				return date;
			}
		};
		S3StorageDriver.SIGV4_THREAD_STATE.set(state);
		try (var driver = new S3StorageDriver<Item, Operation<Item>>("sigv4-state", null,
						S3StorageDriverTest.baseConfig(false, 4, false, null, "127.0.0.1:9024").configVal("storage"), false, 1)) {
			signatures.clear();
			dates.clear();
			for (int i = 0; i < 3; i++) {
				final HttpHeaders headers = new DefaultHttpHeaders();
				headers.set(HttpHeaderNames.HOST, "127.0.0.1:9024");
				headers.set(HttpHeaderNames.CONTENT_LENGTH, 0);
				driver.applyAuthHeaders(headers, HttpMethod.GET, "/bucket/object-" + i, EndpointSelectionTestSupport.CREDENTIAL);
				assertEquals(i + 1, signatures.size());
				assertEquals(i + 1, dates.size());
				assertTrue(headers.get(HttpHeaderNames.AUTHORIZATION).endsWith("Signature=" + signatures.get(i)));
				assertEquals(dates.get(i), headers.get(S3Api.AMZ_DATE_HEADER));
			}
		} finally {
			S3StorageDriver.SIGV4_THREAD_STATE.remove();
		}
	}

	@Test
	void aNewKeyArrayRekeysTheHmac() throws Exception {
		final var state = new S3StorageDriver.SigV4ThreadState();
		final var first = "first-key".getBytes(UTF_8);
		final var second = "second-key".getBytes(UTF_8);
		final var data = "same string to sign";
		assertArrayEquals(freshHmac(data, first), state.sign(data, first));
		assertArrayEquals(freshHmac(data, second), state.sign(data, second));
		assertNotEquals(new String(state.sign(data, first), UTF_8), new String(state.sign(data, second), UTF_8));
		assertArrayEquals(freshHmac(data, first), state.sign(data, first), "switching back rekeys again");
	}

	@Test
	void theDateIsFormattedOncePerSecondAndChangesWithTheSecond() {
		final var state = new S3StorageDriver.SigV4ThreadState();
		final var start = Instant.parse("2026-12-20T07:59:59.100Z");
		final var date = state.amazonDate(start);
		assertEquals(DateUtil.formatAmazon(start), date);
		assertSame(date, state.amazonDate(start.plusMillis(850)), "the same second reuses its text");
		final var next = start.plusMillis(900);
		assertEquals("20261220T080000Z", state.amazonDate(next));
		assertEquals(DateUtil.formatAmazon(next), state.amazonDate(next));
		assertEquals(DateUtil.formatAmazon(start), state.amazonDate(start), "an earlier second is formatted again");
	}
}
