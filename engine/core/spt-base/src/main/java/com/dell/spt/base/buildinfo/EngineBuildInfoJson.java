package com.dell.spt.base.buildinfo;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import java.util.Objects;

/** Canonical schema-1 JSON representation shared by every engine build-information surface. */
public final class EngineBuildInfoJson {

	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final int SCHEMA_VERSION = 1;
	/** The fields that name a build; the build time is left out. */
	private static final List<String> BUILD_FIELDS = List.of("product", "version", "revision", "development", "source_dirty");

	private EngineBuildInfoJson() {}

	/** Whether a record is JSON with the schema version this engine reads. */
	public static boolean readable(final String record) {
		if (record == null) {
			return false;
		}
		try {
			final JsonNode version = MAPPER.readTree(record).path("schema_version");
			return version.isInt() && version.asInt() == SCHEMA_VERSION;
		} catch (final JsonProcessingException e) {
			return false;
		}
	}

	/** Whether two records name the same build, by {@link #BUILD_FIELDS}; a record that is not {@link #readable} names none. */
	public static boolean sameBuild(final String local, final String remote) {
		if (!readable(remote)) {
			return false;
		}
		try {
			final JsonNode localRoot = MAPPER.readTree(local);
			final JsonNode remoteRoot = MAPPER.readTree(remote);
			for (final var field : BUILD_FIELDS) {
				if (!Objects.equals(localRoot.get(field), remoteRoot.get(field))) {
					return false;
				}
			}
			return true;
		} catch (final JsonProcessingException e) {
			return false;
		}
	}

	public static String serialize(final EngineBuildInfo buildInfo) {
		final ObjectNode root = MAPPER.createObjectNode();
		root.put("schema_version", buildInfo.schemaVersion());
		root.put("product", buildInfo.product());
		root.put("version", buildInfo.version());
		root.put("revision", buildInfo.revision());
		root.put("build_time", buildInfo.buildTime());
		root.put("development", buildInfo.development());
		if (buildInfo.sourceDirty() == null) {
			root.putNull("source_dirty");
		} else {
			root.put("source_dirty", buildInfo.sourceDirty());
		}
		try {
			return MAPPER.writeValueAsString(root);
		} catch (final JsonProcessingException e) {
			throw new IllegalStateException("Failed to serialize Engine Build Information", e);
		}
	}
}
