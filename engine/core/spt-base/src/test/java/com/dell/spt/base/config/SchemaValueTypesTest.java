package com.dell.spt.base.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.github.akurilov.commons.collection.TreeUtil;
import com.github.akurilov.confuse.Config;
import com.github.akurilov.confuse.exceptions.InvalidValueTypeException;
import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * A YAML or JSON defaults document's value of a kind its setting cannot take is refused with the
 * setting's whole path, the type it takes and the kind of value given, and an unknown key or a value
 * for a group of settings with the schema branch it was given under. The real schema is used: the
 * test builder's boxed types would accept a {@code null} the engine refuses.
 */
public class SchemaValueTypesTest {

	/** The base schema with the HTTP and S3 settings and the Netty node and TLS settings. */
	public static Map<String, Object> schema() throws Exception {
		final Map<String, Object> netty = Map.of("storage", Map.of("net", Map.of(
						"node", Map.of("addrs", List.class),
						"ssl", Map.of("enabled", boolean.class))));
		return TreeUtil.addBranches(DocumentValueTypesTest.schema(), netty);
	}

	private static Config yaml(final String document) throws Exception {
		return ConfigUtil.loadConfig(document, ConfigFormat.YAML, schema());
	}

	private static Config json(final String document) throws Exception {
		return ConfigUtil.loadConfig(document, ConfigFormat.JSON, schema());
	}

	static Stream<Arguments> wrongTypes() {
		return Stream.of(
						Arguments.of("storage:\n  driver:\n    threads: abc\n", "storage-driver-threads", int.class, String.class),
						Arguments.of("storage:\n  driver:\n    threads: 1.5\n", "storage-driver-threads", int.class, Double.class),
						Arguments.of("storage:\n  driver:\n    threads: 99999999999\n", "storage-driver-threads", int.class, Long.class),
						Arguments.of("storage:\n  driver:\n    threads: [1, 2]\n", "storage-driver-threads", int.class, null),
						Arguments.of("storage:\n  driver:\n    threads: true\n", "storage-driver-threads", int.class, Boolean.class),
						Arguments.of("storage:\n  driver:\n    threads: null\n", "storage-driver-threads", int.class, null),
						Arguments.of("load:\n  op:\n    limit:\n      count: abc\n", "load-op-limit-count", long.class, String.class),
						Arguments.of("load:\n  op:\n    limit:\n      rate: abc\n", "load-op-limit-rate", double.class, String.class),
						Arguments.of("storage:\n  net:\n    node:\n      addrs: {a: b}\n", "storage-net-node-addrs", List.class, null),
						Arguments.of("storage:\n  net:\n    node:\n      addrs: true\n", "storage-net-node-addrs", List.class, Boolean.class),
						Arguments.of("output:\n  metrics:\n    quantiles: 123\n", "output-metrics-quantiles", List.class, Integer.class),
						Arguments.of("load:\n  op:\n    type: true\n", "load-op-type", String.class, Boolean.class),
						Arguments.of("load:\n  op:\n    type: [1]\n", "load-op-type", String.class, null),
						Arguments.of("storage:\n  integrity:\n    mode: [1]\n", "storage-integrity-mode", String.class, null),
						Arguments.of("storage:\n  auth:\n    secret: [topsecret]\n", "storage-auth-secret", String.class, null),
						Arguments.of("storage:\n  auth:\n    secret: 1234567890123456789012\n", "storage-auth-secret", String.class, BigInteger.class));
	}

	/** A {@code null} actual type in the cases stands for a list or map, whose class the reader picks. */
	@ParameterizedTest
	@MethodSource("wrongTypes")
	void aValueOfTheWrongTypeIsRefusedWithTheWholePath(
					final String document, final String path, final Class<?> expectedType, final Class<?> actualType) {
		final var refused = assertThrows(InvalidValueTypeException.class, () -> yaml(document));
		assertEquals(path, refused.path());
		assertEquals(expectedType, refused.expectedType());
		if (actualType != null) {
			assertEquals(actualType, refused.actualType());
		} else if (!document.contains("null")) {
			assertTrue(List.class.isAssignableFrom(refused.actualType()) || Map.class.isAssignableFrom(refused.actualType()),
							String.valueOf(refused.actualType()));
		} else {
			assertNull(refused.actualType());
		}
	}

	@Test
	void aNumberThatDoesNotParseKeepsItsParseFailureAsTheCause() {
		final var refused = assertThrows(InvalidValueTypeException.class,
						() -> yaml("storage:\n  driver:\n    threads: abc\n"));
		assertInstanceOf(NumberFormatException.class, refused.getCause());
	}

	@Test
	void aJsonDocumentIsCheckedTheSameWay() {
		final var refused = assertThrows(InvalidValueTypeException.class,
						() -> json("{\"load\": {\"op\": {\"limit\": {\"count\": \"abc\"}}}}"));
		assertEquals("load-op-limit-count", refused.path());
		assertEquals(String.class, refused.actualType());
		final var unknown = assertThrows(ConfigUtil.SchemaPathException.class,
						() -> json("{\"load\": {\"op\": {\"mysecretkeyname\": 1}}}"));
		assertEquals("load-op", unknown.schemaBranch());
		final var group = assertThrows(ConfigUtil.SchemaPathException.class,
						() -> json("{\"output\": {\"metrics\": 123}}"));
		assertEquals("output-metrics", group.schemaBranch());
		assertTrue(group.expectedMap());
	}

	static Stream<Arguments> wrongOptions() {
		return Stream.of(
						Arguments.of("storage:\n  net:\n    ssl: maybe\n", "storage-net-ssl", true),
						Arguments.of("load:\n  op:\n    recycle: true\n", "load-op-recycle", true),
						Arguments.of("load:\n  op:\n    mysecretkeyname: 1\n", "load-op", false),
						Arguments.of("load:\n  op:\n    op: 1\n", "load-op", false),
						Arguments.of("storage:\n  driver:\n    limit-concurrency: 5\n", "storage-driver", false),
						Arguments.of("storage:\n  driver:\n    limit-concurrency: abc\n", "storage-driver", false),
						Arguments.of("mysecretkeyname: 1\n", null, false));
	}

	@ParameterizedTest
	@MethodSource("wrongOptions")
	void anUnknownKeyOrAValueForAGroupNamesOnlyTheSchemaBranch(
					final String document, final String branch, final boolean expectedMap) {
		final var refused = assertThrows(ConfigUtil.SchemaPathException.class, () -> yaml(document));
		assertEquals(branch, refused.schemaBranch());
		assertEquals(expectedMap, refused.expectedMap());
		if (branch != null) {
			assertFalse(branch.contains("mysecretkeyname"));
		}
	}

	@Test
	void valuesTheConfigurationTakesAreAcceptedAsBefore() throws Exception {
		assertEquals(7, yaml("storage:\n  driver:\n    threads: \"7\"\n").intVal("storage-driver-threads"));
		assertEquals(5, yaml("storage:\n  driver:\n    threads: \"+5\"\n").intVal("storage-driver-threads"));
		assertEquals(5.0, yaml("load:\n  op:\n    limit:\n      rate: 5\n").doubleVal("load-op-limit-rate"));
		assertEquals(List.of("abc"), yaml("storage:\n  net:\n    node:\n      addrs: abc\n").listVal("storage-net-node-addrs"));
		assertEquals("abc", yaml("load:\n  step:\n    limit:\n      time: abc\n").stringVal("load-step-limit-time"));
		assertNull(yaml("storage:\n  auth:\n    secret: null\n").stringVal("storage-auth-secret"));
		assertEquals(3L, json("{\"load\": {\"op\": {\"limit\": {\"count\": 3}}}}").longVal("load-op-limit-count"));
	}
}
