package com.dell.spt.base.config;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.core.util.DefaultIndenter;
import com.fasterxml.jackson.core.util.DefaultPrettyPrinter;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectWriter;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import com.dell.spt.base.logging.Loggers;
import com.github.akurilov.commons.collection.TreeUtil;
import com.github.akurilov.commons.reflection.TypeUtil;
import com.github.akurilov.confuse.Config;
import com.github.akurilov.confuse.exceptions.InvalidValuePathException;
import com.github.akurilov.confuse.exceptions.InvalidValueTypeException;
import com.github.akurilov.confuse.impl.BasicConfig;
import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.Vector;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.openjdk.nashorn.api.scripting.JSObject;

import static com.dell.spt.base.config.ConfigFormat.JSON;
import static com.dell.spt.base.config.ConfigFormat.YAML;

public interface ConfigUtil {

	String MIXED_LOAD_STEP_TYPE = "MixedLoad";

	/** Written in place of credential values in logged configuration; the CLI masks with the same value. */
	String MASKED_VALUE = "***";

	/** Credential leaves under {@code storage.auth} that logged configuration must not reveal. */
	List<String> MASKED_AUTH_KEYS = List.of("uid", "secret", "token");

	/**
	 * Request headers under {@code storage.net.http.headers} whose values carry credentials, so logged
	 * and served configuration must not reveal them. Header names match regardless of case.
	 */
	List<String> MASKED_HEADER_NAMES = List.of("Authorization", "Proxy-Authorization", "Cookie", "x-amz-security-token", "X-Auth-Token");

	/** The command-line path of the {@code storage.auth} credentials, before the leaf name. */
	String AUTH_ARG_PATH_PREFIX = "storage-auth-";

	/** The command-line path of a request header, before the header name. */
	String HEADER_ARG_PATH_PREFIX = "storage-net-http-headers-";

	static ObjectMapper readConfigMapper(final ConfigFormat format, final Map<String, Object> schema)
					throws NoSuchMethodException {
		final ObjectMapper mapper;
		switch (format) {
		case JSON:
			mapper = new ObjectMapper();
			break;
		case YAML:
			mapper = new YAMLMapper();
			break;
		default:
			throw new AssertionError();
		}
		return mapper
						.enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
						.enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
						.enable(SerializationFeature.INDENT_OUTPUT);
	}

	static ObjectWriter writerWithPrettyPrinter(final ObjectMapper om) {
		final var indenter = (DefaultPrettyPrinter.Indenter) new DefaultIndenter("  ", DefaultIndenter.SYS_LF);
		final var printer = new DefaultPrettyPrinter();
		printer.indentObjectsWith(indenter);
		printer.indentArraysWith(indenter);
		om.enable(SerializationFeature.INDENT_OUTPUT);
		return om.writer(printer);
	}

	static ObjectWriter configWriter(final ConfigFormat format) {
		final ObjectMapper mapper;
		switch (format) {
		case JSON:
			mapper = new ObjectMapper();
			break;
		case YAML:
			mapper = new YAMLMapper();
			break;
		default:
			throw new AssertionError();
		}
		return writerWithPrettyPrinter(mapper);
	}

	static Map<String, Object> configTree(final Config config) {
		final var configCopy = (Config) new BasicConfig(config);
		final var configTree = configCopy.mapVal(null);
		for (final var e : configTree.entrySet()) {
			final var val = e.getValue();
			if (val instanceof Config) {
				e.setValue(configTree((Config) val));
			}
		}
		return configTree;
	}

	static String toString(final Config config, final ConfigFormat format) {
		return toString(config, format, null);
	}

	static String toString(final Config config, final ConfigFormat format, final String stepTypeName) {
		final var configTree = configTree(config);
		trimLoadOpNoise(configTree, stepTypeName);
		return writeTree(configTree, format);
	}

	/** Serializes a step configuration for logs and result artifacts, with credential values masked. */
	static String toMaskedString(final Config config, final ConfigFormat format, final String stepTypeName) {
		final var configTree = configTree(config);
		trimLoadOpNoise(configTree, stepTypeName);
		maskCredentials(configTree);
		return writeTree(configTree, format);
	}

	private static String writeTree(final Map<String, Object> configTree, final ConfigFormat format) {
		try {
			return configWriter(format).writeValueAsString(configTree);
		} catch (final JsonProcessingException e) {
			throw new RuntimeException(e);
		}
	}

	/**
	 * Replaces each set {@code storage.auth} credential, and the value of each request header under
	 * {@code storage.net.http.headers} named in {@link #MASKED_HEADER_NAMES}, with {@link #MASKED_VALUE}.
	 * A null or empty value stays as it is. The maps on the way to a masked value are replaced with
	 * copies, so no map shared with the source configuration is modified.
	 */
	static void maskCredentials(final Map<String, Object> configTree) {
		if (!(configTree.get("storage") instanceof Map<?, ?> storage)) {
			return;
		}
		final var maskedStorage = new LinkedHashMap<Object, Object>(storage);
		var masked = false;
		if (storage.get("auth") instanceof Map<?, ?> auth) {
			final var maskedAuth = new LinkedHashMap<Object, Object>(auth);
			for (final var key : MASKED_AUTH_KEYS) {
				maskIfSet(maskedAuth, key);
			}
			maskedStorage.put("auth", maskedAuth);
			masked = true;
		}
		if (storage.get("net") instanceof Map<?, ?> net
						&& net.get("http") instanceof Map<?, ?> http
						&& http.get("headers") instanceof Map<?, ?> headers) {
			final var maskedHeaders = new LinkedHashMap<Object, Object>(headers);
			for (final var name : headers.keySet()) {
				if (name instanceof String headerName && isMaskedHeaderName(headerName)) {
					maskIfSet(maskedHeaders, name);
				}
			}
			final var maskedHttp = new LinkedHashMap<Object, Object>(http);
			maskedHttp.put("headers", maskedHeaders);
			final var maskedNet = new LinkedHashMap<Object, Object>(net);
			maskedNet.put("http", maskedHttp);
			maskedStorage.put("net", maskedNet);
			masked = true;
		}
		if (masked) {
			configTree.put("storage", maskedStorage);
		}
	}

	private static void maskIfSet(final Map<Object, Object> values, final Object key) {
		final var value = values.get(key);
		if (value != null && !value.toString().isEmpty()) {
			values.put(key, MASKED_VALUE);
		}
	}

	/** Whether a request header's value carries a credential: its name is in {@link #MASKED_HEADER_NAMES}, in any case. */
	static boolean isMaskedHeaderName(final String headerName) {
		for (final var masked : MASKED_HEADER_NAMES) {
			if (masked.equalsIgnoreCase(headerName)) {
				return true;
			}
		}
		return false;
	}

	/**
	 * Whether the value at a command-line configuration path, such as {@code storage-auth-secret} or
	 * {@code storage-net-http-headers-Authorization}, is one that {@link #maskCredentials} masks.
	 */
	static boolean isMaskedArgPath(final String path) {
		if (path.startsWith(AUTH_ARG_PATH_PREFIX)) {
			return MASKED_AUTH_KEYS.contains(path.substring(AUTH_ARG_PATH_PREFIX.length()));
		}
		return path.startsWith(HEADER_ARG_PATH_PREFIX)
						&& isMaskedHeaderName(path.substring(HEADER_ARG_PATH_PREFIX.length()));
	}

	/**
	 * A command-line argument as the engine logs it: {@code <name as given>=***} when its value is set
	 * and the name, after the aliasing, is a path {@link #isMaskedArgPath} masks; otherwise the argument
	 * as given. The name is resolved as {@link AliasingUtil#apply} resolves it: the first aliasing entry
	 * with that exact name decides, and its target is cut at the first {@code =}. An argument without
	 * a {@code =} or with an empty value is logged as given, as {@link #maskCredentials} leaves an empty
	 * value.
	 */
	static String maskedArg(final String arg, final List<Map<String, Object>> aliasingConfig) {
		final int valueAt = arg.indexOf(CliArgUtil.ARG_VAL_SEP);
		if (valueAt < 0 || valueAt == arg.length() - 1) {
			return arg;
		}
		final var givenName = arg.substring(0, valueAt);
		final var name = givenName.startsWith(CliArgUtil.ARG_PREFIX)
						? givenName.substring(CliArgUtil.ARG_PREFIX.length())
						: givenName;
		var path = name;
		if (aliasingConfig != null) {
			for (final var entry : aliasingConfig) {
				if (name.equals(entry.get(AliasingUtil.NAME))) {
					if (entry.get(AliasingUtil.TARGET) instanceof String target) {
						final int targetValueAt = target.indexOf(AliasingUtil.ARG_VAL_SEP);
						path = targetValueAt < 0 ? target : target.substring(0, targetValueAt);
					}
					break;
				}
			}
		}
		return isMaskedArgPath(path) ? givenName + CliArgUtil.ARG_VAL_SEP + MASKED_VALUE : arg;
	}

	@SuppressWarnings("unchecked")
	static void trimLoadOpNoise(final Map<String, Object> configTree, final String stepTypeName) {
		if (configTree == null || stepTypeName == null || stepTypeName.isEmpty()) {
			return;
		}
		final Object loadRaw = configTree.get("load");
		if (!(loadRaw instanceof Map)) {
			return;
		}
		final var load = (Map<String, Object>) loadRaw;
		final Object opRaw = load.get("op");
		if (!(opRaw instanceof Map)) {
			return;
		}
		final var op = (Map<String, Object>) opRaw;
		if (MIXED_LOAD_STEP_TYPE.equals(stepTypeName)) {
			final Object weightRaw = op.get("weight");
			if (weightRaw != null && !(weightRaw instanceof Map)) {
				op.remove("weight");
			}
		} else {
			op.remove("weights");
			final Object weightRaw = op.get("weight");
			if (isLegacyMixedWeightMap(weightRaw)) {
				op.remove("weight");
			}
		}
	}

	static boolean isLegacyMixedWeightMap(final Object weightRaw) {
		if (!(weightRaw instanceof Map<?, ?>)) {
			return false;
		}
		final var weightMap = (Map<?, ?>) weightRaw;
		return weightMap.containsKey("get")
						|| weightMap.containsKey("put")
						|| weightMap.containsKey("delete")
						|| weightMap.containsKey("stat");
	}

	static Config loadConfig(final File file, final Map<String, Object> schema)
					throws NoSuchMethodException, IOException {
		final ConfigFormat format;
		if (file.getName().endsWith(".json")) {
			format = JSON;
		} else {
			format = YAML;
		}
		final var mapper = readConfigMapper(format, schema);
		final Map<String, Object> configTree = mapper.readValue(file, new TypeReference<Map<String, Object>>() {
			{}
		});
		validateBooleanValues(schema, configTree, "-");
		DocumentValueTypes.settle(schema, configTree, "-", () -> mapper.getFactory().createParser(file));
		validateSchemaValues(schema, configTree, "-");
		return new BasicConfig("-", schema, configTree);
	}

	static Config loadConfig(final String content, final ConfigFormat format, final Map<String, Object> schema)
					throws NoSuchMethodException, IOException {
		final var mapper = readConfigMapper(format, schema);
		final Map<String, Object> configTree = mapper.readValue(content, new TypeReference<Map<String, Object>>() {
			{}
		});
		validateBooleanValues(schema, configTree, "-");
		DocumentValueTypes.settle(schema, configTree, "-", () -> mapper.getFactory().createParser(content));
		validateSchemaValues(schema, configTree, "-");
		return new BasicConfig("-", schema, configTree);
	}

	/**
	 * Merges the configurations into a new one that shares no nested map or list with them, apart
	 * from the lists {@link #copyList} keeps by reference. {@code addBranches} adds to the first
	 * tree's maps in place, and {@code deepToMap} keeps a map-typed value, such as the HTTP headers,
	 * by reference, so merging the original trees would change the first configuration.
	 */
	static Config merge(final String pathSep, final List<Config> configs) {
		final var schema = configs.stream()
						.map(Config::schema)
						.map(schema0 -> copyMap(schema0, pathSep, ""))
						.reduce(TreeUtil::addBranches)
						.orElseGet(Collections::emptyMap);
		final var configTree = configs.stream()
						.map(Config::deepToMap)
						.map(tree -> copyMap(tree, pathSep, ""))
						.reduce(TreeUtil::addBranches)
						.orElseGet(Collections::emptyMap);
		return new BasicConfig(pathSep, schema, configTree);
	}

	/**
	 * Copies the configuration so that it shares no nested map or list with the original, apart from
	 * the lists {@link #copyList} keeps by reference. {@code new BasicConfig(config)} copies only the
	 * branches and keeps a map- or list-typed value by reference, so setting a header on such a copy
	 * also sets it on the original.
	 */
	static Config copyOf(final Config config) {
		return new BasicConfig(config.pathSep(), config.schema(), copyMap(Config.deepToMap(config), config.pathSep(), ""));
	}

	/**
	 * Copies a map and what it nests. A {@link HashMap}, {@link LinkedHashMap} or {@link TreeMap} is
	 * copied into a map of its own class, because a schema may name that class as a setting's type.
	 * Any other map becomes a {@link LinkedHashMap}, which keeps its order: headers go out in the
	 * order written. Every map is copied, because a configuration branch is a map too. The path,
	 * joined with the separator, names the map's setting in a warning.
	 */
	@SuppressWarnings("unchecked")
	private static <K> Map<K, Object> copyMap(final Map<K, ?> map, final String pathSep, final String path) {
		final Map<K, Object> copy;
		if (map.getClass() == HashMap.class) {
			copy = new HashMap<>();
		} else if (map.getClass() == TreeMap.class) {
			copy = new TreeMap<>(((TreeMap<K, ?>) map).comparator());
		} else {
			copy = new LinkedHashMap<>();
		}
		map.forEach((key, value) -> copy.put(key, copyValue(value, pathSep, path.isEmpty() ? String.valueOf(key) : path + pathSep + key)));
		return copy;
	}

	private static Object copyValue(final Object value, final String pathSep, final String path) {
		if (value instanceof Map<?, ?> map) {
			return copyMap(map, pathSep, path);
		}
		if (value instanceof List<?> list) {
			return copyList(list, pathSep, path);
		}
		return value;
	}

	/**
	 * Copies a list whose copy the JDK defines, with its elements copied as {@link #copyValue} copies
	 * them, and keeps the class, because a schema may name the list's class as the setting's type and
	 * the configuration refuses any other class. The rule goes by the exact class, before anything
	 * reads the list.
	 * <ul>
	 *   <li>An {@link ArrayList}, {@link LinkedList}, {@link Vector} or {@link CopyOnWriteArrayList}, of
	 *       exactly that class, becomes a new list of that class.
	 *   <li>An {@link Arrays#asList} list, such as a list set from text, becomes one of the same class
	 *       and fixed size over a new array: a {@code String[]} when every element is a string or null,
	 *       as in a list set from text, and an {@code Object[]} otherwise. The source's array class is
	 *       not read, so the copy may refuse other values than the source: an {@code Object[]} list of
	 *       only strings becomes a {@code String[]} one, whose {@code set} refuses a non-string, and an
	 *       array of any other class, such as an {@code Integer[]}, becomes an {@code Object[]}, which
	 *       takes any value. A list set from text is the only such list SPT itself makes.
	 *   <li>An immutable JDK list, from {@link List#of}, {@link List#copyOf}, {@link Stream#toList} or
	 *       {@link Collections#singletonList}, is kept when no element copies to a new value, since
	 *       nothing can write it: null queries, serialization and the shared empty lists behave as
	 *       before. Otherwise a {@link List#of} list is rebuilt with {@link List#copyOf}, which refuses
	 *       nulls as it does, a {@link Stream#toList} list, which allows nulls, with that method, and a
	 *       singleton with that method.
	 *   <li>A {@link Collections#unmodifiableList} view is kept when no element copies to a new value.
	 *       Otherwise it becomes an unmodifiable view over a new {@link ArrayList}, or a {@link
	 *       LinkedList} when the source view is not {@link java.util.RandomAccess}, which keeps the
	 *       view's class. A rebuilt view allows nulls and serializes as its new backing list does. When
	 *       reading the view throws or gives no array, it is kept, as before, with one warning naming
	 *       the setting. The read can block while another thread holds a lock on the backing list.
	 * </ul>
	 * Each of these routes reads the source once, into an array with {@code toArray}, and builds the
	 * copy and any comparison from that array; a rebuilt {@link List#of} list without nulls is also
	 * asked whether it holds null, to tell it from a {@link Stream#toList} one. For a view that read
	 * is the backing list's own {@code toArray}, code the copy does not own: it is accepted because
	 * sharing the view would share the maps and lists inside it, and a view is read-only only through
	 * itself, so its owner can still write the backing list. A list, a view's backing list included,
	 * that another thread writes while the copy runs can still fail the copy or give a torn one, as
	 * any unsynchronized read of it can.
	 *
	 * <p>Every other list is kept by reference, with its elements, as a configuration did before: this
	 * copy calls no constructor or method of it. That covers subclasses, an extension's own list
	 * classes, sub-lists, and {@link Collections#synchronizedList} and {@link Collections#checkedList}
	 * views: rebuilding a checked view needs its element type, which only reflection can read. A map
	 * or list held in one is shared with the original.
	 *
	 * @param path the setting's path, joined with {@code pathSep}, for a warning
	 */
	@SuppressWarnings("JdkObsolete") // the copy keeps the class the configuration was given
	private static Object copyList(final List<?> list, final String pathSep, final String path) {
		final Class<?> listClass = list.getClass();
		final boolean view = listClass == JdkListClasses.UNMODIFIABLE_RANDOM_ACCESS
						|| listClass == JdkListClasses.UNMODIFIABLE_SEQUENTIAL;
		final boolean immutable = listClass == JdkListClasses.LIST_OF_ONE_OR_TWO
						|| listClass == JdkListClasses.LIST_OF_N
						|| listClass == JdkListClasses.SINGLETON;
		if (!immutable
						&& !view
						&& listClass != ArrayList.class
						&& listClass != LinkedList.class
						&& listClass != Vector.class
						&& listClass != CopyOnWriteArrayList.class
						&& listClass != JdkListClasses.ARRAYS_AS_LIST) {
			return list;
		}
		final Object[] elements;
		if (view) {
			Object[] read;
			String failure;
			try {
				read = list.toArray();
				failure = read == null ? "toArray returned null" : null;
			} catch (final RuntimeException e) {
				read = null;
				failure = describe(e);
			}
			if (failure != null) {
				Loggers.ERR.warn(
								"Sharing the read-only list {} instead of copying it: its backing list could not be read: {}",
								path.isEmpty() ? listClass.getName() : path, failure);
				return list;
			}
			elements = read;
		} else {
			elements = list.toArray();
		}
		final Object[] copies = new Object[elements.length];
		boolean changed = false;
		for (int i = 0; i < elements.length; i++) {
			copies[i] = copyValue(elements[i], pathSep, path + "[" + i + "]");
			changed |= copies[i] != elements[i];
		}
		if ((immutable || view) && !changed) {
			return list;
		}
		if (view) {
			return Collections.unmodifiableList(listClass == JdkListClasses.UNMODIFIABLE_RANDOM_ACCESS
							? new ArrayList<>(Arrays.asList(copies))
							: new LinkedList<>(Arrays.asList(copies)));
		}
		if (listClass == ArrayList.class) {
			return new ArrayList<>(Arrays.asList(copies));
		}
		if (listClass == LinkedList.class) {
			return new LinkedList<>(Arrays.asList(copies));
		}
		if (listClass == Vector.class) {
			return new Vector<>(Arrays.asList(copies));
		}
		if (listClass == CopyOnWriteArrayList.class) {
			return new CopyOnWriteArrayList<>(copies);
		}
		if (listClass == JdkListClasses.ARRAYS_AS_LIST) {
			return fixedSizeList(copies);
		}
		if (listClass == JdkListClasses.SINGLETON) {
			return Collections.singletonList(copies[0]);
		}
		final List<Object> rebuilt = Arrays.asList(copies).contains(null) || !refusesNullQuery(list)
						? Stream.of(copies).toList()
						: List.copyOf(Arrays.asList(copies));
		return rebuilt.getClass() == listClass ? rebuilt : list;
	}

	/**
	 * An {@link Arrays#asList} list of the copies over a {@code String[]} when every copy is a string
	 * or null, and an {@code Object[]} otherwise. Only the copies' classes are read.
	 */
	private static List<Object> fixedSizeList(final Object[] copies) {
		for (final Object copy : copies) {
			if (copy != null && !(copy instanceof String)) {
				return Arrays.asList(copies);
			}
		}
		final String[] text = Arrays.copyOf(copies, copies.length, String[].class);
		return Arrays.asList((Object[]) text);
	}

	/** The failure for the warning, by class alone when its own message cannot be read. */
	private static String describe(final RuntimeException e) {
		try {
			return e.toString();
		} catch (final RuntimeException unreadable) {
			return e.getClass().getName();
		}
	}

	/** Whether the read-only list throws when asked whether it holds null, as a {@link List#of} list does. */
	private static boolean refusesNullQuery(final List<?> list) {
		try {
			var unused = list.contains(null);
			return false;
		} catch (final NullPointerException e) {
			return true;
		}
	}

	static void flatten(
					final Map<String, Object> configMap,
					final Map<String, String> argValPairs,
					final String sep,
					final String prefix) {
		flatten(configMap, argValPairs, null, sep, prefix);
	}

	/**
	 * Flattens a scenario's configuration map into paths and string values. A list value becomes the
	 * comma-separated string of its elements and, when {@code listVals} is not null, is also recorded
	 * there as the list of those strings, for {@link #validateListValues}; a later value at the same
	 * path replaces it.
	 */
	static void flatten(
					final Map<String, Object> configMap,
					final Map<String, String> argValPairs,
					final Map<String, List<String>> listVals,
					final String sep,
					final String prefix) {
		for (final var k : configMap.keySet()) {
			final var v = scriptArrayAsList(configMap.get(k));
			final var path = prefix == null ? k : (prefix + sep + k);
			if (v instanceof Map) {
				flatten((Map<String, Object>) v, argValPairs, listVals, sep, path);
			} else if (v instanceof List) {
				final var elements = ((List<?>) v).stream()
								.map(e -> e == null ? ":" : e.toString())
								.toList();
				argValPairs.put(path, String.join(",", elements));
				if (listVals != null) {
					listVals.put(path, elements);
				}
			} else {
				argValPairs.put(path, v == null ? null : v.toString());
				if (listVals != null) {
					listVals.remove(path);
				}
			}
		}
	}

	/**
	 * Refuses a list value that its comma-separated string cannot carry, on the settings the schema
	 * types as lists: an element that is empty or holds a comma. The configuration reads the string
	 * back by splitting it at commas, so such an element would otherwise be split or dropped without a
	 * word. An empty list passes; it reads back as one empty element. Each value is checked at the
	 * setting it reaches: an aliasing entry that renames its path checks it at the target, and one
	 * that replaces its value leaves nothing to check.
	 *
	 * @throws IllegalArgumentException naming the setting and the element
	 */
	static void validateListValues(
					final Config config,
					final Map<String, List<String>> listVals,
					final List<Map<String, Object>> aliasingConfig) {
		// The first entry for a name decides, as AliasingUtil.apply applies it: a target path renames
		// the value, and a replacement value or a missing target (which fails the scenario) leaves
		// nothing to check.
		final Map<String, String> renamed = new HashMap<>();
		if (aliasingConfig != null) {
			for (final var entry : aliasingConfig) {
				if (entry.get(AliasingUtil.NAME) instanceof String name && !renamed.containsKey(name)) {
					final var parts = entry.get(AliasingUtil.TARGET) instanceof String target
									? target.split(AliasingUtil.ARG_VAL_SEP, 2)
									: new String[0];
					renamed.put(name, parts.length == 1 ? parts[0] : null);
				}
			}
		}
		for (final var listVal : listVals.entrySet()) {
			final var path = renamed.containsKey(listVal.getKey()) ? renamed.get(listVal.getKey()) : listVal.getKey();
			if (path == null || !isListSetting(config.schema(), path, config.pathSep())) {
				continue;
			}
			final var elements = listVal.getValue();
			for (int i = 0; i < elements.size(); i++) {
				final var element = elements.get(i);
				if (element.isEmpty() || element.contains(",")) {
					throw new IllegalArgumentException(path + ": element " + (i + 1) + " \"" + element
									+ "\" is empty or holds a comma, which a list in a scenario's configuration cannot carry");
				}
			}
		}
	}

	/** Returns whether the schema types the setting at the path as a list. */
	static boolean isListSetting(final Map<String, Object> schema, final String path, final String sep) {
		return schemaNode(schema, path, sep) instanceof Class<?> type && List.class.isAssignableFrom(type);
	}

	/**
	 * Returns the longest leading part of the path that the schema defines, joined with the separator,
	 * or {@code null} when not even its first part is defined. The parts returned are the schema's own
	 * keys, so they never carry text the path's author made up.
	 */
	static String definedPrefix(final Map<String, Object> schema, final String path, final String sep) {
		if (schema == null || path == null || sep == null || sep.isEmpty()) {
			return null;
		}
		Object node = schema;
		final var prefix = new StringBuilder();
		for (final var part : path.split(Pattern.quote(sep), -1)) {
			if (!(node instanceof Map<?, ?> branch) || !branch.containsKey(part)) {
				break;
			}
			if (prefix.length() > 0) {
				prefix.append(sep);
			}
			prefix.append(part);
			node = branch.get(part);
		}
		return prefix.length() == 0 ? null : prefix.toString();
	}

	/** Returns whether the schema types the setting at the path as a boolean. */
	static boolean isBooleanSetting(final Map<String, Object> schema, final String path, final String sep) {
		return isBooleanType(schemaNode(schema, path, sep));
	}

	/**
	 * Returns whether a value given as a string can set the setting at the path: any value for a
	 * setting the schema does not type as a boolean, and {@code true} or {@code false}, in any case, for
	 * one it does. The configuration reads any other string as false, so {@code yes}, {@code 1} or an
	 * empty value would otherwise turn the setting off without a word. A null value passes.
	 */
	static boolean isAcceptedBooleanValue(
					final Map<String, Object> schema, final String path, final String sep, final String value) {
		return value == null || isTrueOrFalse(value) || !isBooleanSetting(schema, path, sep);
	}

	/**
	 * Refuses a scenario's value for a boolean setting other than {@code true} or {@code false}; see
	 * {@link #isAcceptedBooleanValue}. The values are those of {@link #flatten}, after the aliasing.
	 *
	 * @throws InvalidBooleanValueException naming the setting and the value
	 */
	static void validateBooleanValues(final Config config, final Map<String, String> argValPairs) {
		for (final var argValPair : argValPairs.entrySet()) {
			final var path = argValPair.getKey();
			final var value = argValPair.getValue();
			if (!isAcceptedBooleanValue(config.schema(), path, config.pathSep(), value)) {
				throw notTrueOrFalse(path, value);
			}
		}
	}

	/**
	 * Refuses a string other than {@code true} or {@code false} at a boolean setting of a configuration
	 * tree read from a defaults file or a run request. Such a file states a boolean as YAML or JSON
	 * {@code true} or {@code false}; a quoted {@code "true"} or {@code "false"} passes, as on the
	 * command line, and any other string would read as false. A value of another type is left to
	 * {@link #validateSchemaValues}, which refuses it.
	 *
	 * @throws InvalidBooleanValueException naming the setting and the value
	 */
	static void validateBooleanValues(
					final Map<String, Object> schema, final Map<String, Object> configTree, final String sep) {
		if (schema != null && configTree != null) {
			validateBooleanValues(schema, configTree, sep, null);
		}
	}

	private static void validateBooleanValues(
					final Map<?, ?> schema, final Map<?, ?> configTree, final String sep, final String prefix) {
		for (final var node : configTree.entrySet()) {
			final var key = String.valueOf(node.getKey());
			final var path = prefix == null ? key : prefix + sep + key;
			final var type = schema.get(node.getKey());
			final var value = node.getValue();
			if (type instanceof Map<?, ?> branchSchema && value instanceof Map<?, ?> branch) {
				validateBooleanValues(branchSchema, branch, sep, path);
			} else if (isBooleanType(type) && value instanceof String text && !isTrueOrFalse(text)) {
				throw notTrueOrFalse(path, text);
			}
		}
	}

	/**
	 * Refuses a value of a defaults tree, read from a defaults file or a run request, that the
	 * configuration would refuse, before it builds the configuration: a value its setting cannot take,
	 * a key the schema does not define, or a value that is not a map for a group of settings. The walk
	 * follows the configuration's own, and checks a value with the same {@link TypeUtil} calls, so it
	 * accepts what the configuration accepts. It gives the refusal the setting's whole path: the
	 * configuration's own throws a {@link NumberFormatException} with no path and quoting the value,
	 * or a type or path exception whose path repeats the last key.
	 *
	 * @throws InvalidValueTypeException for a value its setting cannot take, with the parse or cast
	 *     failure as its cause
	 * @throws SchemaPathException for an unknown key or a group given a value that is not a map
	 */
	static void validateSchemaValues(
					final Map<String, Object> schema, final Map<String, Object> configTree, final String sep) {
		if (schema != null && configTree != null) {
			validateSchemaValues(schema, configTree, sep, null);
		}
	}

	/**
	 * An unknown key, or a value that is not a map for a group of settings, in a defaults tree. It
	 * carries the schema branch the walk was in, made of the schema's own keys, so that a message can
	 * name it without the key the document gave; splitting the path on the separator instead would
	 * read a dashed key such as {@code limit-concurrency} as {@code limit} and {@code concurrency}.
	 */
	final class SchemaPathException extends InvalidValuePathException {

		private final String schemaBranch;
		private final boolean expectedMap;

		SchemaPathException(final String fullPath, final String schemaBranch, final boolean expectedMap) {
			super(fullPath);
			this.schemaBranch = schemaBranch;
			this.expectedMap = expectedMap;
		}

		/**
		 * The schema branch the unknown key was given under, or {@code null} at the top level; or, when
		 * {@link #expectedMap()}, the group given a value that is not a map.
		 */
		public String schemaBranch() {
			return schemaBranch;
		}

		/** Whether a group was given a value that is not a map, rather than an unknown key given. */
		public boolean expectedMap() {
			return expectedMap;
		}
	}

	private static void validateSchemaValues(
					final Map<?, ?> schema, final Map<?, ?> configTree, final String sep, final String prefix) {
		for (final var node : configTree.entrySet()) {
			final var rawKey = node.getKey();
			final var key = String.valueOf(rawKey);
			final var path = prefix == null ? key : prefix + sep + key;
			final var schemaVal = schema.get(rawKey);
			final var value = node.getValue();
			if (schemaVal == null) {
				throw new SchemaPathException(path, prefix, false);
			}
			if (schemaVal instanceof Map<?, ?> branchSchema) {
				if (value instanceof Map<?, ?> branch) {
					validateSchemaValues(branchSchema, branch, sep, path);
				} else {
					throw new SchemaPathException(path, path, true);
				}
			} else if (schemaVal instanceof Class<?> expectedType) {
				if (value == null) {
					if (expectedType.isPrimitive()) {
						throw new InvalidValueTypeException(path, expectedType, null);
					}
				} else if (!TypeUtil.typeEquals(expectedType, value.getClass())) {
					try {
						TypeUtil.typeConvert(value, expectedType);
					} catch (final ClassCastException | NumberFormatException e) {
						final var invalid = new InvalidValueTypeException(path, expectedType, value.getClass());
						invalid.initCause(e);
						throw invalid;
					}
				}
			}
		}
	}

	/**
	 * Returns the schema entry (a {@link Class} for a leaf or a {@link Map} for a branch) at {@code path},
	 * or {@code null} when the path is not defined in {@code schema}.
	 */
	static Object schemaNode(final Map<String, Object> schema, final String path, final String sep) {
		if (schema == null || path == null || sep == null || sep.isEmpty()) {
			return null;
		}
		Object node = schema;
		for (final var part : path.split(Pattern.quote(sep), -1)) {
			if (!(node instanceof Map<?, ?> branch) || !branch.containsKey(part)) {
				return null;
			}
			node = branch.get(part);
		}
		return node;
	}

	/**
	 * Resolves {@code path} to a schema-defined leaf path made strictly of schema keys, or {@code null}
	 * when it does not name one. Handles Confuse 1.2.1's duplicated leaf segment (e.g.
	 * {@code storage-driver-threads-threads} -> {@code storage-driver-threads}) only when the exact
	 * path is not itself a schema leaf.
	 */
	static String resolveSchemaLeafPath(final Map<String, Object> schema, final String path, final String sep) {
		if (schema == null || path == null || sep == null || sep.isEmpty()) {
			return null;
		}
		if (schemaNode(schema, path, sep) instanceof Class<?>) {
			return path;
		}
		final int lastSep = path.lastIndexOf(sep);
		if (lastSep <= 0) {
			return null;
		}
		final var trimmed = path.substring(0, lastSep);
		final var tail = path.substring(lastSep + sep.length());
		final int prevSep = trimmed.lastIndexOf(sep);
		final var prevSegment = prevSep < 0 ? trimmed : trimmed.substring(prevSep + sep.length());
		if (tail.equals(prevSegment) && schemaNode(schema, trimmed, sep) instanceof Class<?>) {
			return trimmed;
		}
		return null;
	}

	/**
	 * The plain name of the type a schema leaf takes, for a message that names a refused setting:
	 * {@code int}, {@code long}, {@code number}, {@code boolean}, {@code string}, {@code list},
	 * {@code map}, or {@code value} for any other type.
	 */
	static String schemaTypeName(final Class<?> type) {
		if (type == int.class || type == Integer.class
						|| type == short.class || type == Short.class
						|| type == byte.class || type == Byte.class) {
			return "int";
		}
		if (type == long.class || type == Long.class) {
			return "long";
		}
		if (type == double.class || type == Double.class || type == float.class || type == Float.class) {
			return "number";
		}
		if (isBooleanType(type)) {
			return "boolean";
		}
		if (type == String.class) {
			return "string";
		}
		if (type != null && List.class.isAssignableFrom(type)) {
			return "list";
		}
		if (type != null && Map.class.isAssignableFrom(type)) {
			return "map";
		}
		return "value";
	}

	/**
	 * Sets each value of a scenario's flattened settings, as {@code argValPairs.forEach(config::val)}
	 * does, but refuses a value its setting cannot take with an {@link InvalidValueTypeException} for
	 * the whole path, so that {@link ScenarioConfigurationException#publicMessage()} can name the
	 * setting: the configuration itself throws a {@link NumberFormatException} with no path and
	 * quoting the value, or a type exception naming the leaf key only. A refusal at a path the schema
	 * does not type as a leaf is thrown as it is.
	 */
	static void setValues(final Config config, final Map<String, String> argValPairs) {
		final var schema = config.schema();
		final var sep = config.pathSep();
		for (final var argValPair : argValPairs.entrySet()) {
			final var path = argValPair.getKey();
			final var value = argValPair.getValue();
			try {
				config.val(path, value);
			} catch (final NumberFormatException | ClassCastException | InvalidValueTypeException e) {
				if (!(schemaNode(schema, path, sep) instanceof Class<?> expectedType)) {
					throw e;
				}
				final var refused = new InvalidValueTypeException(
								path, expectedType, value == null ? null : value.getClass());
				refused.initCause(e);
				throw refused;
			}
		}
	}

	private static boolean isBooleanType(final Object type) {
		return type == boolean.class || type == Boolean.class;
	}

	private static boolean isTrueOrFalse(final String value) {
		return "true".equalsIgnoreCase(value) || "false".equalsIgnoreCase(value);
	}

	private static InvalidBooleanValueException notTrueOrFalse(final String path, final String value) {
		return new InvalidBooleanValueException(path, path + ": \"" + value + "\" is not true or false");
	}

	/**
	 * A scenario's JavaScript array reaches Java as a Nashorn mirror, which is a {@link Map} keyed by
	 * its indexes; it stands for the list of its elements.
	 */
	private static Object scriptArrayAsList(final Object value) {
		if (value instanceof JSObject array && array.isArray()) {
			final var length = ((Number) array.getMember("length")).intValue();
			final var elements = new ArrayList<Object>(length);
			for (var i = 0; i < length; i++) {
				elements.add(array.getSlot(i));
			}
			return elements;
		}
		return value;
	}
}
