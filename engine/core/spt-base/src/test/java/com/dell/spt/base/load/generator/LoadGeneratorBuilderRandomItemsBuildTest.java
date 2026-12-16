package com.dell.spt.base.load.generator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.dell.spt.base.Constants;
import com.dell.spt.base.config.CliArgUtil;
import com.dell.spt.base.config.ConfigUtil;
import com.dell.spt.base.config.RandomItemsConfig;
import com.dell.spt.base.config.TestConfigBuilder;
import com.dell.spt.base.control.run.RunTerminalException;
import com.dell.spt.base.integrity.IntegrityTerminalException;
import com.dell.spt.base.item.DataItem;
import com.dell.spt.base.item.IntegrityManifestDataItem;
import com.dell.spt.base.item.ItemFactory;
import com.dell.spt.base.item.ItemType;
import com.dell.spt.base.item.io.CsvFileItemInput;
import com.dell.spt.base.item.io.IntegrityManifestItemInput;
import com.dell.spt.base.item.io.ItemInputFactory;
import com.dell.spt.base.item.io.RandomItemInput;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.load.step.client.ItemInputFileSlicer;
import com.dell.spt.base.load.step.file.FileManager;
import com.dell.spt.base.storage.driver.StorageDriver;
import com.github.akurilov.commons.io.Input;
import com.github.akurilov.confuse.Config;
import com.github.akurilov.confuse.SchemaProvider;
import java.io.ByteArrayOutputStream;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

/**
 * {@link LoadGeneratorBuilderImpl#build()} with random items, given its input the way an engine gets it: the
 * entry node slices the items file, and the engine reads its slice back as a binary file, which has no
 * {@code .csv} suffix. The shipped schema and defaults are the configuration.
 */
class LoadGeneratorBuilderRandomItemsBuildTest {

	private static final int COUNT = 40;

	@SuppressWarnings("unchecked")
	private static final ItemFactory<DataItem> ITEMS = (ItemFactory<DataItem>) ItemType.getItemFactory(ItemType.DATA);

	@TempDir
	Path dir;

	/** The shipped schema and defaults, as an engine loads them. */
	private static Config shippedConfig() throws Exception {
		final var schema = SchemaProvider.resolve(Constants.APP_NAME, Thread.currentThread().getContextClassLoader())
						.stream()
						.findFirst()
						.orElseThrow();
		final URL defaults = LoadGeneratorBuilderRandomItemsBuildTest.class.getClassLoader().getResource("config/defaults.yaml");
		return ConfigUtil.loadConfig(Path.of(defaults.toURI()).toFile(), schema);
	}

	/** Slices {@code source} for one engine and writes the slice to a file named as the engine names it. */
	private Path sliceOf(final Input<DataItem> source) throws Exception {
		final Map<String, ByteArrayOutputStream> written = new ConcurrentHashMap<>();
		final FileManager manager = mock(FileManager.class);
		when(manager.newTmpFileName()).thenReturn("slice-0");
		doAnswer(call -> {
			written.computeIfAbsent(call.getArgument(0), ignored -> new ByteArrayOutputStream())
							.writeBytes(call.getArgument(1));
			return null;
		}).when(manager).writeToFile(anyString(), any());
		final Config sliceConfig = shippedConfig();
		try (source;
						var slicer = new ItemInputFileSlicer("step", List.of(manager), List.of(sliceConfig), source, 16)) {
			assertTrue(slicer.distributedItems() > 0);
		}
		final Path slice = dir.resolve("slice-0");
		Files.write(slice, written.get("slice-0").toByteArray());
		assertFalse(slice.toString().endsWith(".csv"), "read back as a binary file, as on an engine");
		return slice;
	}

	private Path manifestSlice() throws Exception {
		return manifestSlice("bucket-a,flat,10,\n" + "bucket-b,dir/nested,20,\n");
	}

	private Path manifestSlice(final String rows) throws Exception {
		final Path manifest = dir.resolve("manifest.csv");
		Files.writeString(manifest, "bucket,key,size,version_id\n" + rows);
		@SuppressWarnings({"unchecked", "rawtypes"
		})
		final Input<DataItem> input = (Input) new IntegrityManifestItemInput(manifest);
		return sliceOf(input);
	}

	private Path csvSlice() throws Exception {
		final Path csv = dir.resolve("items.csv");
		Files.writeString(csv, "/b/one,0,10,0/0\n/b/two,1,20,0/0\n");
		return sliceOf(new CsvFileItemInput<>(csv, ITEMS));
	}

	private static Config readOf(final Path slice) throws Exception {
		final Config config = shippedConfig();
		config.val("item-input-file", slice.toString());
		config.val("load-op-type", "read");
		config.val("load-op-limit-count", (long) COUNT);
		return config;
	}

	/** Turns random items on the way the engine applies its command line, recycle off as the CLI renders. */
	private static void randomItemsOn(final Config config) {
		CliArgUtil.parseArgs("--load-op-randomItems=true", "--load-op-recycle-mode=false").forEach(config::val);
	}

	@SuppressWarnings("unchecked")
	private static StorageDriver<DataItem, Operation<DataItem>> collectingDriver(final List<Operation<DataItem>> received)
					throws Exception {
		final StorageDriver<DataItem, Operation<DataItem>> driver = mock(StorageDriver.class);
		when(driver.put(any(Operation.class))).thenAnswer(call -> received.add(call.getArgument(0)));
		when(driver.put(anyList(), anyInt(), anyInt())).thenAnswer(call -> {
			final List<Operation<DataItem>> ops = call.getArgument(0);
			final int from = call.getArgument(1);
			final int to = call.getArgument(2);
			// By index: the generator's operation buffer doesn't support subList.
			for (int i = from; i < to; i++) {
				received.add(ops.get(i));
			}
			return to - from;
		});
		when(driver.put(anyList())).thenAnswer(call -> {
			final List<Operation<DataItem>> ops = call.getArgument(0);
			for (int i = 0; i < ops.size(); i++) {
				received.add(ops.get(i));
			}
			return ops.size();
		});
		return driver;
	}

	/** Raw, as the other builder tests use it: the builder's generic bounds don't fit a plain operation. */
	@SuppressWarnings({"rawtypes", "unchecked"
	})
	private static LoadGeneratorBuilderImpl builder(
					final Config config, final StorageDriver<DataItem, Operation<DataItem>> driver) {
		return new LoadGeneratorBuilderImpl()
						.authConfig(config.configVal("storage-auth"))
						.itemConfig(config.configVal("item"))
						.itemFactory(ITEMS)
						.itemType(ItemType.DATA)
						.loadConfig(config.configVal("load"))
						.loadOperationsOutput(driver)
						.originIndex(0);
	}

	private static List<Operation<DataItem>> run(final Config config, final StorageDriver<DataItem, Operation<DataItem>> driver,
					final List<Operation<DataItem>> received) throws Exception {
		try (LoadGenerator generator = builder(config, driver).build()) {
			generator.start();
			assertTrue(generator.await(30, TimeUnit.SECONDS), "a count-limited read ends");
		}
		return received;
	}

	@Test
	void theShippedDefaultsLeaveRandomItemsOffAndTheDriverUntouched() throws Exception {
		final Config config = readOf(csvSlice());
		assertFalse(RandomItemsConfig.enabled(config.configVal("load").configVal("op")));
		final List<Operation<DataItem>> received = new CopyOnWriteArrayList<>();
		final var driver = collectingDriver(received);
		run(config, driver, received);
		verify(driver, never()).limitMissingObjectWarnings();
		assertFalse(received.isEmpty());
	}

	@Test
	void aSlicedManifestIsReadAtRandomWithEveryBucketKept() throws Exception {
		final Config config = readOf(manifestSlice());
		randomItemsOn(config);
		final List<Operation<DataItem>> received = new CopyOnWriteArrayList<>();
		final var driver = collectingDriver(received);
		run(config, driver, received);
		verify(driver, times(1)).limitMissingObjectWarnings();
		assertEquals(COUNT, received.size());
		final var expected = Map.of(
						"flat", new String[]{"bucket-a", null, "10"
						},
						"dir/nested", new String[]{"bucket-b", null, "20"
						});
		final List<String> seen = new ArrayList<>();
		for (final var op : received) {
			final var item = assertInstanceOf(IntegrityManifestDataItem.class, op.item());
			final String[] row = expected.get(item.name());
			assertEquals(row[0], item.bucket(), item.name());
			assertEquals(row[1], item.versionId(), item.name());
			assertEquals(Long.parseLong(row[2]), item.size(), item.name());
			seen.add(item.name());
		}
		assertTrue(seen.containsAll(expected.keySet()), "both rows are picked: " + seen);
	}

	/**
	 * Through the slice the step client writes: a row whose read would address another object than
	 * cleanup deletes is refused before any operation.
	 */
	@Test
	void aSlicedManifestWithAVersionOrAnEmptyKeySegmentIsRefused() throws Exception {
		for (final String row : List.of("bucket-b,report,20,v1\n", "bucket-b,/invoice,20,\n")) {
			final Config config = readOf(manifestSlice("bucket-a,flat,10,\n" + row));
			randomItemsOn(config);
			final List<Operation<DataItem>> received = new CopyOnWriteArrayList<>();
			final var driver = collectingDriver(received);
			final var failure = assertThrows(RunTerminalException.class, () -> builder(config, driver).build(), row);
			assertEquals(IntegrityTerminalException.Category.INPUT, failure.category(), row);
			assertTrue(received.isEmpty(), row);
		}
	}

	/**
	 * On the entry node: with the check a random-items step passes, a row the engines would refuse fails
	 * the distribution, even when it falls to the second engine, and no slice is kept. Without it, the
	 * first engine would start reading its share before the second refused its own.
	 */
	@Test
	void theEntryNodeRefusesARowBeforeAnyEngineGetsItsShare() throws Exception {
		final Path manifest = dir.resolve("two-engines.csv");
		Files.writeString(manifest, "bucket,key,size,version_id\n" + "bucket-a,flat,10,\n" + "bucket-b,report,20,v1\n");
		final List<FileManager> managers = List.of(mock(FileManager.class), mock(FileManager.class));
		for (int i = 0; i < managers.size(); i++) {
			when(managers.get(i).newTmpFileName()).thenReturn("slice-" + i);
		}
		@SuppressWarnings({"unchecked", "rawtypes"
		})
		final Input<DataItem> input = (Input) new IntegrityManifestItemInput(manifest);
		try (input) {
			final var failure = assertThrows(
							RunTerminalException.class,
							() -> new ItemInputFileSlicer(
											"step", managers, List.of(shippedConfig(), shippedConfig()), input, 16, false, null,
											RandomItemInput::refuseManifestRow));
			assertEquals(IntegrityTerminalException.Category.INPUT, failure.category());
			assertTrue(failure.getMessage().contains("version_id"), failure.getMessage());
		}
		verify(managers.get(0)).deleteFile("slice-0");
		verify(managers.get(1)).deleteFile("slice-1");
	}

	@Test
	void aSlicedCsvIsReadAtRandomWithEveryItemKept() throws Exception {
		final Config config = readOf(csvSlice());
		randomItemsOn(config);
		final List<Operation<DataItem>> received = new CopyOnWriteArrayList<>();
		final var driver = collectingDriver(received);
		run(config, driver, received);
		verify(driver, times(1)).limitMissingObjectWarnings();
		assertEquals(COUNT, received.size());
		final List<String> seen = new ArrayList<>();
		for (final var op : received) {
			final DataItem item = op.item();
			final boolean one = item.name().endsWith("one");
			assertTrue(one || item.name().endsWith("two"), item.name());
			assertEquals(one ? 0 : 1, item.offset(), item.name());
			assertEquals(one ? 10 : 20, item.size(), item.name());
			seen.add(one ? "one" : "two");
		}
		assertTrue(seen.containsAll(List.of("one", "two")), "both items are picked: " + seen);
	}

	@Test
	void recycleOnIsRefusedBeforeAnyInputIsOpened() throws Exception {
		final Config config = readOf(csvSlice());
		randomItemsOn(config);
		config.val("load-op-recycle-mode", true);
		final List<Operation<DataItem>> received = new CopyOnWriteArrayList<>();
		final var driver = collectingDriver(received);
		try (MockedStatic<ItemInputFactory> factory = Mockito.mockStatic(ItemInputFactory.class)) {
			final var failure = assertThrows(RunTerminalException.class, () -> builder(config, driver).build());
			assertEquals(IntegrityTerminalException.Category.CONFIGURATION, failure.category());
			assertTrue(failure.getMessage().contains("recycle"), failure.getMessage());
			factory.verifyNoInteractions();
		}
		verify(driver, never()).limitMissingObjectWarnings();
	}

	/** The full merged schema with values that leave the setting out, as configs built in code do. */
	@Test
	void theFullSchemaWithTheSettingUnsetReadsAsOff() {
		final Config config = TestConfigBuilder.config();
		final Config op = config.configVal("load").configVal("op");
		assertTrue(op.schema().containsKey("randomItems"), "the merged schema declares it");
		assertEquals(null, op.mapVal(null).get("randomItems"), "and the values leave it unset");
		assertFalse(RandomItemsConfig.enabled(op));
	}
}
