package com.dell.spt.base.control.run;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.dell.spt.base.concurrent.SingleTaskExecutor;
import com.dell.spt.base.buildinfo.EngineBuildInfoProvider;
import com.dell.spt.base.config.DocumentValueTypesTest;
import com.dell.spt.base.config.IllegalConfigurationException;
import com.dell.spt.base.config.InvalidBooleanValueException;
import com.dell.spt.base.config.InvalidTextValueException;
import com.dell.spt.base.config.SchemaValueTypesTest;
import com.github.akurilov.confuse.exceptions.InvalidValuePathException;
import com.github.akurilov.confuse.exceptions.InvalidValueTypeException;
import com.github.akurilov.confuse.impl.BasicConfig;
import com.dell.spt.base.config.TestConfigBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.servlet.http.Part;
import java.io.PrintWriter;
import java.io.StringWriter;
import com.dell.spt.base.control.ApiStatus;
import com.dell.spt.base.load.step.LoadStepManagerService;
import com.dell.spt.base.load.step.linear.LinearLoadStepExtension;
import com.dell.spt.base.integrity.IntegrityTerminalException;

/**
 * Test for RunServlet focusing on:
 * 1. DELETE endpoint returning 200 OK instead of 500 (Phase 2)
 * 2. Proper error handling in stop operations
 * 3. If-Match header handling
 */
class RunServletTest {

	@Mock
	private Run mockRun;
	@Mock
	private SingleTaskExecutor mockScenarioExecutor;
	@Mock
	private HttpServletRequest mockRequest;
	@Mock
	private HttpServletResponse mockResponse;

	@BeforeEach
	void setUp() {
		MockitoAnnotations.openMocks(this);
	}

	@Test
	void testStopRunIfMatches_RunIdMatches_ReturnsOk() {
		// Phase 2 fix: DELETE should return 200 OK when run ID matches
		long runId = 12345L;
		when(mockRun.runId()).thenReturn(runId);
		when(mockScenarioExecutor.task()).thenReturn(null); // Task cleared after stop

		RunServlet.stopRunIfMatchesAndSetResponse(mockRun, mockResponse, runId, mockScenarioExecutor);

		verify(mockScenarioExecutor, times(1)).stop(mockRun);
		verify(mockResponse, times(1)).setStatus(HttpServletResponse.SC_OK);
		verify(mockResponse, never()).setStatus(HttpServletResponse.SC_NOT_FOUND);
	}

	@Test
	void incomingRunVersionOverrideCannotRedefineEngineIdentity() throws Exception {
		final Part defaultsPart = defaultsPart("run:\n  version: user-value\n");

		final var merged = RunServlet.mergeIncomingWithLocalConfig(
						defaultsPart, mockResponse, TestConfigBuilder.config());

		assertEquals(EngineBuildInfoProvider.global().snapshot().version(), merged.stringVal("run-version"));
	}

	@ParameterizedTest
	@ValueSource(strings = {
			"{}\n",
			"output:\n  color: false\n",
			"run:\n  id: 123456789\n"
	})
	void partialIncomingConfigurationsReceiveTheImmutableVersion(final String incomingConfig) throws Exception {
		final var merged = RunServlet.mergeIncomingWithLocalConfig(
						defaultsPart(incomingConfig), mockResponse, TestConfigBuilder.config());

		assertEquals(EngineBuildInfoProvider.global().snapshot().version(), merged.stringVal("run-version"));
	}

	@Test
	void localDefaultsAreProjectedAfterTheFinalMerge() throws Exception {
		final var merged = RunServlet.mergeIncomingWithLocalConfig(null, mockResponse, TestConfigBuilder.config());

		assertEquals(EngineBuildInfoProvider.global().snapshot().version(), merged.stringVal("run-version"));
	}

	private static final String DEFAULTS_SETTING_EVERY_MAP = """
					storage:
					  net:
					    http:
					      headers:
					        posted: "1"
					      uri:
					        args:
					          posted: "1"
					    nodeInterfaces:
					      posted: "1"
					  object:
					    tagging:
					      tags:
					        posted: "1"
					""";

	@ParameterizedTest
	@ValueSource(strings = {
			"storage-net-http-headers",
			"storage-net-http-uri-args",
			"storage-object-tagging-tags",
			"storage-net-nodeInterfaces"
	})
	void whatARunWithoutDefaultsSetsInAMapStaysOutOfTheNodeConfig(final String setting) throws Exception {
		final var node = TestConfigBuilder.configWithMapSettings();

		final var run = RunServlet.mergeIncomingWithLocalConfig(null, mockResponse, node);
		run.val(setting + "-marker", "run1");
		run.<Object> mapVal(setting).put("direct", "run1");

		assertEquals(Map.of("base", "1", "marker", "run1", "direct", "run1"), run.mapVal(setting));
		assertEquals(Map.of("base", "1"), node.mapVal(setting));
		assertEquals(
						Map.of("base", "1"),
						RunServlet.mergeIncomingWithLocalConfig(null, mockResponse, node).mapVal(setting));
	}

	@ParameterizedTest
	@ValueSource(strings = {
			"storage-net-http-headers",
			"storage-net-http-uri-args",
			"storage-object-tagging-tags",
			"storage-net-nodeInterfaces"
	})
	void whatARunWithDefaultsSetsInAMapStaysOutOfTheNodeConfig(final String setting) throws Exception {
		final var node = TestConfigBuilder.configWithMapSettings();

		final var run = RunServlet.mergeIncomingWithLocalConfig(
						defaultsPart(DEFAULTS_SETTING_EVERY_MAP), mockResponse, node);
		run.val(setting + "-marker", "run1");

		assertEquals(Map.of("base", "1", "posted", "1", "marker", "run1"), run.mapVal(setting));
		assertEquals(Map.of("base", "1"), node.mapVal(setting));
		assertEquals(
						Map.of("base", "1"),
						RunServlet.mergeIncomingWithLocalConfig(null, mockResponse, node).mapVal(setting));
	}

	@Test
	void aRunSharesNoListWithTheNodeConfig() throws Exception {
		final var node = TestConfigBuilder.configWithMapSettings();
		node.val("storage-net-interfaces", "eth0"); // set from text, as an engine argument is

		final var withoutDefaults = RunServlet.mergeIncomingWithLocalConfig(null, mockResponse, node);
		final var withDefaults = RunServlet.mergeIncomingWithLocalConfig(defaultsPart("{}\n"), mockResponse, node);

		assertEquals(List.of("eth0"), withoutDefaults.listVal("storage-net-interfaces"));
		assertEquals(List.of("eth0"), withDefaults.listVal("storage-net-interfaces"));
		assertNotSame(node.listVal("storage-net-interfaces"), withoutDefaults.listVal("storage-net-interfaces"));
		assertNotSame(node.listVal("storage-net-interfaces"), withDefaults.listVal("storage-net-interfaces"));
		// a list set from text holds only text, and so does the run's copy of it
		for (final var config : List.of(node, withoutDefaults, withDefaults)) {
			final List<Object> interfaces = config.listVal("storage-net-interfaces");
			assertThrows(ArrayStoreException.class, () -> interfaces.set(0, 1));
		}
	}

	@Test
	@SuppressWarnings("unchecked")
	void aRunsChangeToAMapInAReadOnlyListStaysOutOfTheNextRun() throws Exception {
		final var node = TestConfigBuilder.configWithMapSettings();
		final Map<String, Object> entry = new LinkedHashMap<>(Map.of("name", "eth0"));
		node.val("storage-net-interfaces", Collections.unmodifiableList(new ArrayList<>(List.of(entry))));

		for (final boolean withDefaults : List.of(false, true)) {
			final var firstRun = RunServlet.mergeIncomingWithLocalConfig(
							withDefaults ? defaultsPart("{}\n") : null, mockResponse, node);
			((Map<String, Object>) firstRun.<Object> listVal("storage-net-interfaces").get(0)).put("name", "changed");

			final var secondRun = RunServlet.mergeIncomingWithLocalConfig(
							withDefaults ? defaultsPart("{}\n") : null, mockResponse, node);

			assertEquals(List.of(Map.of("name", "eth0")), secondRun.listVal("storage-net-interfaces"));
			assertEquals(Map.of("name", "eth0"), entry);
		}
	}

	/** {@code spt run --engine-override load-op-shuffle=no} posts the value as the text "no". */
	@Test
	void aRefusedBooleanInPostedDefaultsIsNamedInTheBadRequestBody() throws Exception {
		final var stepSvc = mock(LoadStepManagerService.class);
		final var servlet = new RunServlet(null, Collections.emptyList(), null, TestConfigBuilder.config(), null,
						stepSvc, new ApiStatus(), mockScenarioExecutor);
		when(mockRequest.getHeader("Content-Type")).thenReturn("multipart/form-data; boundary=b");
		final Part defaults = defaultsPart("load:\n  op:\n    shuffle: \"no\"\n");
		when(mockRequest.getPart("defaults")).thenReturn(defaults);
		final var body = new StringWriter();
		when(mockResponse.getWriter()).thenReturn(new PrintWriter(body));

		servlet.doPost(mockRequest, mockResponse);

		verify(mockResponse).setStatus(HttpServletResponse.SC_BAD_REQUEST);
		verify(mockResponse).setContentType("text/plain; charset=UTF-8");
		assertEquals("load-op-shuffle: expected boolean, got string", body.toString());
		verify(mockScenarioExecutor, never()).execute(any());
	}

	/** {@code spt run --engine-override storage.net.http.uri.args.tid=7} on an older CLI posts a number. */
	@Test
	void aJsonDefaultsPartSendsNumericUriArgumentsAndHeadersAsWritten() throws Exception {
		final Part defaults = defaultsPart(
						"{\"storage\": {\"net\": {\"http\": {\"uri\": {\"args\": {\"tid\": 7, \"r\": 1.50}},"
										+ " \"headers\": {\"X-Id\": 7, \"X-On\": true}}},"
										+ " \"object\": {\"tagging\": {\"tags\": {\"k\": 1e3}}}}}",
						"application/json");
		final var config = RunServlet.configFromPart(defaults, mockResponse, DocumentValueTypesTest.schema());
		assertEquals("7", config.mapVal("storage-net-http-uri-args").get("tid"));
		assertEquals("1.50", config.mapVal("storage-net-http-uri-args").get("r"));
		assertEquals("7", config.mapVal("storage-net-http-headers").get("X-Id"));
		assertEquals("true", config.mapVal("storage-net-http-headers").get("X-On"));
		assertEquals("1000.0", config.mapVal("storage-object-tagging-tags").get("k"));
	}

	/** A part without a JSON content type is read as YAML first, which reads JSON too. */
	@Test
	void aJsonDefaultsPartOfUnknownTypeIsSettledToo() throws Exception {
		final Part defaults = defaultsPart(
						"{\"storage\": {\"net\": {\"http\": {\"uri\": {\"args\": {\"tid\": 0.10}}}}}}",
						"application/octet-stream");
		final var config = RunServlet.configFromPart(defaults, mockResponse, DocumentValueTypesTest.schema());
		assertEquals("0.10", config.mapVal("storage-net-http-uri-args").get("tid"));
	}

	@Test
	void aRefusedTextValueInPostedDefaultsIsNamedInTheBadRequestBody() throws Exception {
		final var body = new StringWriter();
		when(mockResponse.getWriter()).thenReturn(new PrintWriter(body));
		final var failure = assertThrows(InvalidTextValueException.class, () -> RunServlet.configFromPart(
						defaultsPart("run:\n  comment: 12345\n"), mockResponse,
						DocumentValueTypesTest.schema()));

		RunServlet.setBadRequestResponse(mockResponse, failure);

		verify(mockResponse).setStatus(HttpServletResponse.SC_BAD_REQUEST);
		verify(mockResponse).setContentType("text/plain; charset=UTF-8");
		assertEquals("run-comment: the value is read as a number, not text; quote it", body.toString());
	}

	@Test
	void anyOtherBadRequestKeepsItsEmptyBody() throws Exception {
		RunServlet.setBadRequestResponse(mockResponse, new IllegalStateException("internal detail"));

		verify(mockResponse).setStatus(HttpServletResponse.SC_BAD_REQUEST);
		verify(mockResponse, never()).getWriter();
	}

	private static final String SECRET = "AKIAFAKESECRET9876543210";

	/** Each posted document, and the 400 body it answers: the setting and its type, never the value or key. */
	@ParameterizedTest
	@CsvSource(delimiter = '|', textBlock = """
					storage:\\n  driver:\\n    threads: SECRET\\n | storage-driver-threads: expected int, got string
					storage:\\n  driver:\\n    threads: true\\n | storage-driver-threads: expected int, got boolean
					storage:\\n  driver:\\n    threads: [1, 2]\\n | storage-driver-threads: expected int, got list
					storage:\\n  driver:\\n    threads:\\n      a: 1\\n | storage-driver-threads: expected int, got map
					storage:\\n  driver:\\n    threads: 1.5\\n | storage-driver-threads: expected int, got number
					storage:\\n  driver:\\n    threads: 99999999999\\n | storage-driver-threads: expected int, got long
					storage:\\n  driver:\\n    threads: null\\n | storage-driver-threads: expected int, got null
					load:\\n  op:\\n    limit:\\n      count: SECRET\\n | load-op-limit-count: expected long, got string
					load:\\n  op:\\n    limit:\\n      count: true\\n | load-op-limit-count: expected long, got boolean
					load:\\n  op:\\n    limit:\\n      count: null\\n | load-op-limit-count: expected long, got null
					load:\\n  op:\\n    limit:\\n      rate: SECRET\\n | load-op-limit-rate: expected number, got string
					load:\\n  op:\\n    limit:\\n      rate: true\\n | load-op-limit-rate: expected number, got boolean
					load:\\n  batch:\\n    size: SECRET\\n | load-batch-size: expected int, got string
					output:\\n  metrics:\\n    quantiles: 123\\n | output-metrics-quantiles: expected list, got int
					storage:\\n  targetBucket:\\n    names: true\\n | storage-targetBucket-names: expected list, got boolean
					storage:\\n  net:\\n    node:\\n      addrs: {a: SECRET}\\n | storage-net-node-addrs: expected list, got map
					storage:\\n  net:\\n    node:\\n      addrs: true\\n | storage-net-node-addrs: expected list, got boolean
					item:\\n  data:\\n    ranges:\\n      fixed:\\n        a: 1\\n | item-data-ranges-fixed: expected list, got map
					storage:\\n  net:\\n    nodeInterfaces: SECRET\\n | storage-net-nodeInterfaces: expected map, got string
					load:\\n  op:\\n    type: true\\n | load-op-type: expected string, got boolean
					load:\\n  op:\\n    type: [1]\\n | load-op-type: expected string, got list
					storage:\\n  integrity:\\n    mode: [1]\\n | storage-integrity-mode: expected string, got list
					storage:\\n  auth:\\n    secret: [SECRET]\\n | storage-auth-secret: expected string, got list
					storage:\\n  auth:\\n    secret: 1234567890123456789012\\n | storage-auth-secret: expected string, got number
					load:\\n  op:\\n    shuffle: 1\\n | load-op-shuffle: expected boolean, got int
					load:\\n  op:\\n    shuffle: null\\n | load-op-shuffle: expected boolean, got null
					load:\\n  op:\\n    shuffle: SECRET\\n | load-op-shuffle: expected boolean, got string
					load:\\n  op:\\n    recycle: true\\n | load-op-recycle: expected map
					storage:\\n  net:\\n    ssl: maybe\\n | storage-net-ssl: expected map
					load:\\n  op:\\n    op: 1\\n | invalid configuration option under "load-op"
					load:\\n  op:\\n    SECRET: 1\\n | invalid configuration option under "load-op"
					load:\\n  "op-SECRET": 1\\n | invalid configuration option under "load"
					load:\\n  "op-recycle": true\\n | invalid configuration option under "load"
					storage:\\n  driver:\\n    limit-concurrency: 5\\n | invalid configuration option under "storage-driver"
					storage:\\n  driver:\\n    limit-concurrency: abc\\n | invalid configuration option under "storage-driver"
					SECRET: 1\\n | invalid configuration option
					{"load": {"op": {"limit": {"count": "SECRET"}}}} | load-op-limit-count: expected long, got string
					{"storage": {"driver": {"threads": [1]}}} | storage-driver-threads: expected int, got list
					{"load": {"op": {"SECRET": 1}}} | invalid configuration option under "load-op"
					""")
	void aSettingOfTheWrongTypeIsNamedInTheBadRequestBodyWithoutTheValue(
					final String document, final String expectedBody) throws Exception {
		final var content = document.replace("\\n", "\n").replace("SECRET", SECRET);
		final var stepSvc = mock(LoadStepManagerService.class);
		final var servlet = new RunServlet(null, Collections.emptyList(), null,
						new BasicConfig("-", SchemaValueTypesTest.schema()), null, stepSvc, new ApiStatus(),
						mockScenarioExecutor);
		final var contentType = content.startsWith("{") ? "application/json" : "application/yaml";
		final Part defaults = defaultsPart(content, contentType);
		when(mockRequest.getHeader("Content-Type")).thenReturn("multipart/form-data; boundary=b");
		when(mockRequest.getPart("defaults")).thenReturn(defaults);
		final var body = new StringWriter();
		when(mockResponse.getWriter()).thenReturn(new PrintWriter(body));

		servlet.doPost(mockRequest, mockResponse);

		verify(mockResponse).setStatus(HttpServletResponse.SC_BAD_REQUEST);
		verify(mockResponse).setContentType("text/plain; charset=UTF-8");
		assertEquals(expectedBody, body.toString(), content);
		assertFalse(body.toString().contains(SECRET), body.toString());
		assertFalse(body.toString().contains("123456789"), body.toString());
		verify(mockScenarioExecutor, never()).execute(any());
	}

	@Test
	void aRefusalFromAnotherRouteIsCheckedAgainstTheSchemaBeforeItIsNamed() throws Exception {
		final var schema = SchemaValueTypesTest.schema();
		// The configuration's own refusal doubles the leaf key
		assertEquals("storage-driver-threads: expected int, got boolean", RunServlet.badRequestMessage(
						new InvalidValueTypeException("storage-driver-threads-threads", int.class, Boolean.class), schema, "-"));
		assertEquals(RunServlet.UNPLACED_VALUE_TYPE, RunServlet.badRequestMessage(
						new InvalidValueTypeException("storage-auth-" + SECRET, int.class, String.class), schema, "-"));
		assertEquals("invalid configuration option under \"load-op-recycle\"", RunServlet.badRequestMessage(
						new InvalidValuePathException("load-op-recycle-recycle"), schema, "-"));
		assertEquals(RunServlet.UNPLACED_OPTION, RunServlet.badRequestMessage(
						new InvalidValuePathException(SECRET), schema, "-"));
		assertEquals(RunServlet.UNPLACED_BOOLEAN, RunServlet.badRequestMessage(
						new InvalidBooleanValueException("load-op-limit-count", SECRET), schema, "-"));
		assertEquals(RunServlet.UNPLACED_BOOLEAN, RunServlet.badRequestMessage(
						new InvalidBooleanValueException(SECRET, SECRET), schema, "-"));
	}

	@Test
	void aSchemaRefusalWithNoSchemaToCheckItAgainstAnswersAGenericBody() throws Exception {
		final var body = new StringWriter();
		when(mockResponse.getWriter()).thenReturn(new PrintWriter(body));

		RunServlet.setBadRequestResponse(mockResponse,
						new IllegalStateException(new InvalidValueTypeException("storage-driver-threads", int.class, String.class)));

		verify(mockResponse).setStatus(HttpServletResponse.SC_BAD_REQUEST);
		assertEquals(RunServlet.UNPLACED_VALUE_TYPE, body.toString());
	}

	@Test
	void aCyclicCauseChainEndsTheWalk() throws Exception {
		final var schema = SchemaValueTypesTest.schema();
		final var a = new IllegalStateException("a");
		final var b = new IllegalStateException("b", a);
		a.initCause(b);
		assertNull(RunServlet.badRequestMessage(a, schema, "-"));

		final var wrapper = new IllegalStateException("wrapper");
		final var refused = new InvalidValueTypeException("load-op-limit-count", long.class, String.class);
		wrapper.initCause(refused);
		refused.initCause(wrapper);
		assertEquals("load-op-limit-count: expected long, got string", RunServlet.badRequestMessage(wrapper, schema, "-"));
	}

	/**
	 * A refusal raised while the run's steps are built, inside {@code POST /run}, answers its public
	 * message: {@code spt run --engine-override storage.integrity.mode=bogus} and a standalone DELETE
	 * whose time limit is not a duration.
	 */
	@ParameterizedTest
	@CsvSource(delimiter = '|', textBlock = """
					storage:\\n  integrity:\\n    mode: SECRET\\n | storage.integrity.mode has an unsupported value; valid values: none, metadata
					load:\\n  op:\\n    delete:\\n      standalone: true\\n  step:\\n    limit:\\n      time: SECRET\\n | Standalone DELETE needs load-step-limit-time as a duration, such as 30s, 5m or 1h
					{"load": {"op": {"delete": {"standalone": true}}, "step": {"limit": {"time": "abc"}}}} | Standalone DELETE needs load-step-limit-time as a duration, such as 30s, 5m or 1h
					""")
	void aRefusalWhileTheStepsAreBuiltIsNamedInTheBadRequestBodyWithoutTheValue(
					final String document, final String expectedBody) throws Exception {
		final var content = document.replace("\\n", "\n").replace("SECRET", SECRET);
		final var servlet = new RunServlet(null, List.of(new LinearLoadStepExtension<>()), null,
						TestConfigBuilder.config(), null, mock(LoadStepManagerService.class), new ApiStatus(),
						mockScenarioExecutor);
		final Part defaults = defaultsPart(content, content.startsWith("{") ? "application/json" : "application/yaml");
		when(mockRequest.getHeader("Content-Type")).thenReturn("multipart/form-data; boundary=b");
		when(mockRequest.getPart("defaults")).thenReturn(defaults);
		final Part scenario = defaultsPart("Load.run();\n", "application/javascript");
		when(mockRequest.getPart("scenario")).thenReturn(scenario);
		final var body = new StringWriter();
		when(mockResponse.getWriter()).thenReturn(new PrintWriter(body));

		servlet.doPost(mockRequest, mockResponse);

		verify(mockResponse).setStatus(HttpServletResponse.SC_BAD_REQUEST);
		verify(mockResponse).setContentType("text/plain; charset=UTF-8");
		assertEquals(expectedBody, body.toString(), content);
		assertFalse(body.toString().contains(SECRET), body.toString());
		verify(mockScenarioExecutor, never()).execute(any());
	}

	@Test
	void aPublicRefusalAnywhereInTheCausesIsTheBadRequestBody() throws Exception {
		final var schema = SchemaValueTypesTest.schema();
		final var refusal = IllegalConfigurationException.publicFailure(
						"storage.integrity.mode has unsupported value: " + SECRET, "the public message", null);
		assertEquals("the public message", RunServlet.badRequestMessage(refusal, schema, "-"));
		final var stepFailure = new IntegrityTerminalException(IntegrityTerminalException.Category.CONFIGURATION,
						"step", "invalid storage.integrity configuration", refusal);
		assertEquals("the public message", RunServlet.badRequestMessage(stepFailure, schema, "-"));
		assertEquals("the public message", RunServlet.badRequestMessage(new IllegalStateException(refusal), null, "-"));
	}

	@Test
	void aSchemaRefusalIsNamedBeforeAPublicRefusalThatWrapsIt() throws Exception {
		final var refused = new InvalidValueTypeException("load-op-limit-count", long.class, String.class);
		final var wrapper = IllegalConfigurationException.publicFailure("log", "the public message", refused);
		assertEquals("load-op-limit-count: expected long, got string",
						RunServlet.badRequestMessage(wrapper, SchemaValueTypesTest.schema(), "-"));
	}

	/** A refusal whose site did not vet a public message keeps the empty body: its message may quote a value. */
	@Test
	void aRefusalWithoutAPublicMessageKeepsItsEmptyBody() throws Exception {
		final var refusal = new IllegalConfigurationException("storage.integrity.mode has unsupported value: " + SECRET);
		assertNull(RunServlet.badRequestMessage(refusal, SchemaValueTypesTest.schema(), "-"));

		RunServlet.setBadRequestResponse(mockResponse, new IllegalStateException(refusal));

		verify(mockResponse).setStatus(HttpServletResponse.SC_BAD_REQUEST);
		verify(mockResponse, never()).getWriter();
	}

	private static Part defaultsPart(final String content) throws IOException {
		return defaultsPart(content, "application/yaml");
	}

	private static Part defaultsPart(final String content, final String contentType) throws IOException {
		final Part defaultsPart = mock(Part.class);
		when(defaultsPart.getInputStream()).thenReturn(new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8)));
		when(defaultsPart.getContentType()).thenReturn(contentType);
		return defaultsPart;
	}

	@Test
	void testStopRunIfMatches_RunIdMatches_TaskStillActive_ReturnsOkWithWarning() {
		// Phase 2 fix: Even if task is still active after stop, should return OK with warning log
		long runId = 12345L;
		when(mockRun.runId()).thenReturn(runId);
		when(mockScenarioExecutor.task()).thenReturn(mockRun); // Task still active

		RunServlet.stopRunIfMatchesAndSetResponse(mockRun, mockResponse, runId, mockScenarioExecutor);

		verify(mockScenarioExecutor, times(1)).stop(mockRun);
		verify(mockResponse, times(1)).setStatus(HttpServletResponse.SC_OK);
		verify(mockResponse, never()).setStatus(HttpServletResponse.SC_INTERNAL_SERVER_ERROR);
	}

	@Test
	void testStopRunIfMatches_RunIdDoesNotMatch_ReturnsNotFound() {
		// Should return 404 when run ID doesn't match
		long runId = 12345L;
		long differentRunId = 67890L;
		when(mockRun.runId()).thenReturn(runId);

		RunServlet.stopRunIfMatchesAndSetResponse(mockRun, mockResponse, differentRunId, mockScenarioExecutor);

		verify(mockScenarioExecutor, never()).stop(any());
		verify(mockResponse, times(1)).setStatus(HttpServletResponse.SC_NOT_FOUND);
		verify(mockResponse, never()).setStatus(HttpServletResponse.SC_OK);
	}

	@Test
	void testStopRunIfMatches_MultipleStopCallsWithSameId() {
		// Verify multiple stop calls with same ID are handled gracefully
		long runId = 12345L;
		when(mockRun.runId()).thenReturn(runId);
		when(mockScenarioExecutor.task()).thenReturn(null);

		// Call stop twice with same run ID
		RunServlet.stopRunIfMatchesAndSetResponse(mockRun, mockResponse, runId, mockScenarioExecutor);
		RunServlet.stopRunIfMatchesAndSetResponse(mockRun, mockResponse, runId, mockScenarioExecutor);

		// Both calls should succeed (return OK)
		verify(mockScenarioExecutor, times(2)).stop(mockRun);
		verify(mockResponse, times(2)).setStatus(HttpServletResponse.SC_OK);
	}

	@Test
	void testSetRunMatchesResponse_IdMatches() {
		// Verify GET operation with matching run ID
		long runId = 12345L;
		when(mockRun.runId()).thenReturn(runId);

		RunServlet.setRunMatchesResponse(mockRun, mockResponse, runId);

		verify(mockResponse, times(1)).setStatus(HttpServletResponse.SC_OK);
	}

	@Test
	void testSetRunMatchesResponse_IdDoesNotMatch() {
		// Verify GET operation with non-matching run ID
		long runId = 12345L;
		long differentRunId = 67890L;
		when(mockRun.runId()).thenReturn(runId);

		RunServlet.setRunMatchesResponse(mockRun, mockResponse, differentRunId);

		verify(mockResponse, times(1)).setStatus(HttpServletResponse.SC_NO_CONTENT);
	}

	@Test
	void testSetRunExistsResponse() {
		// Verify HEAD operation sets correct status and headers
		long runId = 12345L;
		when(mockRun.runId()).thenReturn(runId);

		RunServlet.setRunExistsResponse(mockRun, mockResponse);

		verify(mockResponse, times(1)).setStatus(HttpServletResponse.SC_OK);
		verify(mockResponse, times(1)).setHeader("ETAG", String.valueOf(runId));
	}

	// NEW TESTS FOR GET ENDPOINT BUG FIXES

	@Test
	void testExtractRequestTimestampAndApply_MissingIfMatchHeader_Returns400() throws IOException {
		// Test GET /run without If-Match header should return 400 Bad Request
		RunServlet servlet = createMockServlet();
		Enumeration<String> emptyHeaders = Collections.emptyEnumeration();
		when(mockRequest.getHeaders("If-Match")).thenReturn(emptyHeaders);

		servlet.extractRequestTimestampAndApply(mockRequest, mockResponse, (run, runId) -> {});

		verify(mockResponse, times(1)).sendError(
						HttpServletResponse.SC_BAD_REQUEST, "Missing header: If-Match");
	}

	@Test
	void testExtractRequestTimestampAndApply_InvalidRunIdFormat_Returns400() throws IOException {
		// Test GET /run with invalid (non-numeric) If-Match header should return 400
		RunServlet servlet = createMockServlet();
		Enumeration<String> invalidHeaders = Collections.enumeration(Collections.singletonList("invalid-run-id"));
		when(mockRequest.getHeaders("If-Match")).thenReturn(invalidHeaders);

		servlet.extractRequestTimestampAndApply(mockRequest, mockResponse, (run, runId) -> {});

		verify(mockResponse, times(1)).sendError(
						HttpServletResponse.SC_BAD_REQUEST, "Invalid run ID format: invalid-run-id");
	}

	@Test
	void testExtractRequestTimestampAndApply_ValidRunId_CallsConsumer() throws IOException {
		// Test GET /run with valid If-Match header processes correctly
		RunServlet servlet = createMockServlet();
		String validRunId = "12345";
		Enumeration<String> validHeaders = Collections.enumeration(Collections.singletonList(validRunId));
		when(mockRequest.getHeaders("If-Match")).thenReturn(validHeaders);
		when(mockRun.runId()).thenReturn(12345L);

		// Mock the applyForActiveRunIfAny behavior - simulate active run
		doAnswer(invocation -> {
			@SuppressWarnings("unchecked")
			java.util.function.BiConsumer<Run, HttpServletResponse> action = invocation.getArgument(1);
			action.accept(mockRun, mockResponse);
			return null;
		}).when(servlet).applyForActiveRunIfAny(eq(mockResponse), any());

		boolean[] consumerCalled = {false
		};
		servlet.extractRequestTimestampAndApply(mockRequest, mockResponse, (run, runId) -> {
			assertEquals(mockRun, run);
			assertEquals(12345L, runId.longValue());
			consumerCalled[0] = true;
		});

		assertTrue(consumerCalled[0], "Consumer should have been called with valid run ID");
		verify(mockResponse, never()).sendError(anyInt(), anyString());
	}

	@Test
	void testDoGet_MissingIfMatchHeader_Returns400() throws IOException {
		// Integration test: Verify doGet method properly handles missing If-Match header
		RunServlet servlet = createMockServlet();
		Enumeration<String> emptyHeaders = Collections.emptyEnumeration();
		when(mockRequest.getHeaders("If-Match")).thenReturn(emptyHeaders);

		servlet.doGet(mockRequest, mockResponse);

		verify(mockResponse, times(1)).sendError(
						HttpServletResponse.SC_BAD_REQUEST, "Missing header: If-Match");
	}

	@Test
	void testDoGet_InvalidRunIdFormat_Returns400() throws IOException {
		// Integration test: Verify doGet method properly handles invalid run ID format
		RunServlet servlet = createMockServlet();
		Enumeration<String> invalidHeaders = Collections.enumeration(Collections.singletonList("not-a-number"));
		when(mockRequest.getHeaders("If-Match")).thenReturn(invalidHeaders);

		servlet.doGet(mockRequest, mockResponse);

		verify(mockResponse, times(1)).sendError(
						HttpServletResponse.SC_BAD_REQUEST, "Invalid run ID format: not-a-number");
	}

	/**
	 * Helper method to create a RunServlet instance for testing.
	 * Uses minimal mocking to focus on the method under test.
	 */
	private RunServlet createMockServlet() {
		return spy(new RunServlet(
						null, // clsLoader - not needed for these tests
						Collections.emptyList(), // extensions - not needed
						null, // metricsMgr - not needed  
						null, // aggregatedConfigWithArgs - not needed
						null, // appHomePath - not needed
						null,  // scenarioStepSvc - not needed
						new com.dell.spt.base.control.ApiStatus()));
	}

	// ================================================================================
	// CRITICAL REGRESSION PREVENTION TESTS
	// These tests prevent the exact bug we just fixed from happening again
	// ================================================================================

	@Nested
	@DisplayName("Critical Regression Prevention Tests")
	class CriticalRegressionPrevention {

		@ParameterizedTest
		@ValueSource(strings = {"", "invalid-run-id", "not-a-number", "abc123", "12.34", "null", "undefined"
		})
		@DisplayName("CRITICAL: Client errors must NEVER return 500 (should be 400)")
		void testClientErrorsNeverReturn500(String ifMatchValue) throws IOException {
			// This test would have caught the original bug!
			// The bug: Long.parseLong(null) threw NumberFormatException -> 500 error
			// Expected: Should return 400 Bad Request for client mistakes

			RunServlet servlet = createMockServlet();

			if (ifMatchValue.isEmpty()) {
				// Test missing If-Match header
				when(mockRequest.getHeaders("If-Match")).thenReturn(Collections.emptyEnumeration());
			} else {
				// Test invalid If-Match header values
				when(mockRequest.getHeaders("If-Match"))
								.thenReturn(Collections.enumeration(List.of(ifMatchValue)));
			}

			// CRITICAL: This should NEVER throw an uncaught exception (which would be 500)
			assertDoesNotThrow(() -> {
				servlet.extractRequestTimestampAndApply(mockRequest, mockResponse, (run, runId) -> {});
			}, "Client error should not throw exception - should handle gracefully with 400 status");

			// Should always call sendError with 4xx status, never let exceptions escape
			verify(mockResponse, times(1)).sendError(eq(HttpServletResponse.SC_BAD_REQUEST), anyString());
			verify(mockResponse, never()).sendError(eq(HttpServletResponse.SC_INTERNAL_SERVER_ERROR), anyString());
		}

		@ParameterizedTest
		@CsvSource({
				"doGet, GET /run",
				"doDelete, DELETE /run"
		})
		@DisplayName("CRITICAL: All HTTP methods handle invalid headers gracefully")
		void testAllHttpMethodsHandleInvalidHeaders(String methodName, String description) throws Exception {
			// Test that both GET and DELETE handle missing If-Match header properly
			// This ensures consistent error handling across all endpoints

			RunServlet servlet = createMockServlet();
			when(mockRequest.getHeaders("If-Match")).thenReturn(Collections.emptyEnumeration());

			Method method = RunServlet.class.getDeclaredMethod(methodName,
							HttpServletRequest.class, HttpServletResponse.class);

			// Should not throw - should handle gracefully with 400
			assertDoesNotThrow(() -> {
				method.invoke(servlet, mockRequest, mockResponse);
			}, description + " should handle missing If-Match header gracefully");

			verify(mockResponse, times(1)).sendError(HttpServletResponse.SC_BAD_REQUEST, "Missing header: If-Match");
		}

		@Test
		@DisplayName("CRITICAL: Realistic HTTP request parsing edge cases")
		void testRealisticHttpRequestParsingEdgeCases() throws IOException {
			// Test edge cases that occur in real HTTP processing
			RunServlet servlet = createMockServlet();

			// Edge Case 1: Headers collection that returns null when empty
			when(mockRequest.getHeaders("If-Match")).thenReturn(Collections.emptyEnumeration());

			assertDoesNotThrow(() -> {
				servlet.doGet(mockRequest, mockResponse);
			}, "Empty headers enumeration should be handled gracefully");

			verify(mockResponse, times(1)).sendError(HttpServletResponse.SC_BAD_REQUEST, "Missing header: If-Match");

			// Reset for next test
			reset(mockResponse);

			// Edge Case 2: Headers with whitespace or special characters  
			when(mockRequest.getHeaders("If-Match"))
							.thenReturn(Collections.enumeration(Arrays.asList("  ", "\t", "\n")));

			assertDoesNotThrow(() -> {
				servlet.doGet(mockRequest, mockResponse);
			}, "Whitespace-only header values should be handled gracefully");

			// Should attempt to parse and fail gracefully
			verify(mockResponse, times(1)).sendError(eq(HttpServletResponse.SC_BAD_REQUEST), anyString());
		}

		@ParameterizedTest
		@ValueSource(strings = {
				"9223372036854775808", // Long.MAX_VALUE + 1 (overflow)
				"-9223372036854775809", // Long.MIN_VALUE - 1 (underflow)  
				"1.0", // Float format
				"1e10", // Scientific notation
				"0x1234", // Hexadecimal
				"", // Empty string
				" ", // Space
				"null", // String "null"
				"undefined" // String "undefined"
		})
		@DisplayName("CRITICAL: Number parsing edge cases handled gracefully")
		void testNumberParsingEdgeCases(String invalidRunId) throws IOException {
			// Test various inputs that could cause Long.parseLong() to fail
			// These should all return 400 Bad Request, not 500 Internal Server Error

			RunServlet servlet = createMockServlet();
			when(mockRequest.getHeaders("If-Match"))
							.thenReturn(Collections.enumeration(List.of(invalidRunId)));

			assertDoesNotThrow(() -> {
				servlet.extractRequestTimestampAndApply(mockRequest, mockResponse, (run, runId) -> {});
			}, "Invalid run ID '" + invalidRunId + "' should not cause server error");

			verify(mockResponse, times(1)).sendError(eq(HttpServletResponse.SC_BAD_REQUEST),
							contains("Invalid run ID format: " + invalidRunId));
		}

		@Test
		@DisplayName("CRITICAL: Null header processing matches real HTTP behavior")
		void testNullHeaderProcessingRealism() throws IOException {
			// Simulate the exact conditions that caused the original bug
			RunServlet servlet = createMockServlet();

			// This simulates what happens when getHeaders() returns an enumeration
			// that produces null when findAny().orElse(null) is called
			when(mockRequest.getHeaders("If-Match")).thenReturn(new Enumeration<String>() {
				@Override
				public boolean hasMoreElements() {
					return false; // Empty enumeration
				}

				@Override
				public String nextElement() {
					return null; // Should never be called, but return null if it is
				}
			});

			// The original bug: this would try to parse null and throw NumberFormatException  
			assertDoesNotThrow(() -> {
				servlet.extractRequestTimestampAndApply(mockRequest, mockResponse, (run, runId) -> {});
			}, "Null header value should be detected before parsing");

			// Should detect null and return proper client error
			verify(mockResponse, times(1)).sendError(HttpServletResponse.SC_BAD_REQUEST, "Missing header: If-Match");
			verify(mockResponse, never()).sendError(eq(HttpServletResponse.SC_INTERNAL_SERVER_ERROR), anyString());
		}
	}
}
