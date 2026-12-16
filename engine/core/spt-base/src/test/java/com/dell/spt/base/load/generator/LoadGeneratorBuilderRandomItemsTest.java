package com.dell.spt.base.load.generator;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dell.spt.base.config.RandomItemsConfig;
import com.dell.spt.base.control.run.RunTerminalException;
import com.dell.spt.base.integrity.IntegrityTerminalException;
import com.dell.spt.base.item.DataItem;
import com.dell.spt.base.item.DataItemFactoryImpl;
import com.dell.spt.base.item.IntegrityManifestDataItem;
import com.dell.spt.base.item.ItemType;
import com.dell.spt.base.item.TransferConvertBuffer;
import com.dell.spt.base.item.io.CsvItemInput;
import com.dell.spt.base.item.io.NewItemInput;
import com.dell.spt.base.item.io.RandomItemInput;
import com.dell.spt.base.item.op.OpType;
import com.github.akurilov.commons.io.Input;
import com.github.akurilov.confuse.Config;
import com.github.akurilov.confuse.impl.BasicConfig;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.Mockito;

class LoadGeneratorBuilderRandomItemsTest {

	private static Input<DataItem> items() {
		return new CsvItemInput<>(
						new ByteArrayInputStream("/b/a,0,10,0/0\n/b/b,1,10,0/0\n".getBytes(StandardCharsets.UTF_8)),
						new DataItemFactoryImpl<>());
	}

	private static RunTerminalException refusal(final org.junit.jupiter.api.function.Executable call) {
		final var failure = assertThrows(RunTerminalException.class, call);
		assertEquals(IntegrityTerminalException.Category.CONFIGURATION, failure.category());
		return failure;
	}

	@Test
	void aReadOfDataItemsPassesTheSettingsChecks() {
		assertDoesNotThrow(
						() -> LoadGeneratorBuilderImpl.refuseRandomItemsSettings(OpType.READ, ItemType.DATA, false, false));
	}

	@Test
	void aFiniteInputIsWrappedInARandomInput() {
		final var input = LoadGeneratorBuilderImpl.randomItems(items());
		final var random = assertInstanceOf(RandomItemInput.class, input);
		assertEquals(2, random.size());
	}

	@ParameterizedTest
	@EnumSource(value = OpType.class, names = "READ", mode = EnumSource.Mode.EXCLUDE)
	void anyOtherOperationIsRefusedAndPointsAtTheFlag(final OpType opType) {
		final var failure = refusal(
						() -> LoadGeneratorBuilderImpl.refuseRandomItemsSettings(opType, ItemType.DATA, false, false));
		assertTrue(failure.getMessage().contains("only for read"), failure.getMessage());
		assertTrue(failure.getMessage().contains("--random-objects"), failure.getMessage());
	}

	@ParameterizedTest
	@EnumSource(value = ItemType.class, names = "DATA", mode = EnumSource.Mode.EXCLUDE)
	void anItemTypeOtherThanDataIsRefused(final ItemType itemType) {
		final var failure = refusal(
						() -> LoadGeneratorBuilderImpl.refuseRandomItemsSettings(OpType.READ, itemType, false, false));
		assertTrue(failure.getMessage().contains("data items only"), failure.getMessage());
	}

	@Test
	void recycleIsRefused() {
		final var failure = refusal(
						() -> LoadGeneratorBuilderImpl.refuseRandomItemsSettings(OpType.READ, ItemType.DATA, true, false));
		assertTrue(failure.getMessage().contains("recycle"), failure.getMessage());
	}

	@Test
	void shuffleIsRefused() {
		final var failure = refusal(
						() -> LoadGeneratorBuilderImpl.refuseRandomItemsSettings(OpType.READ, ItemType.DATA, false, true));
		assertTrue(failure.getMessage().contains("shuffle"), failure.getMessage());
	}

	@Test
	void anEndlessInputIsRefusedAndClosed() throws Exception {
		@SuppressWarnings("unchecked")
		final Input<DataItem> generated = Mockito.mock(NewItemInput.class);
		final var failure = refusal(() -> LoadGeneratorBuilderImpl.randomItems(generated));
		assertTrue(failure.getMessage().contains("finite item input"), failure.getMessage());
		Mockito.verify(generated).close();
		Mockito.verifyNoMoreInteractions(generated);
	}

	@Test
	void aMissingInputIsRefused() {
		final var failure = refusal(() -> LoadGeneratorBuilderImpl.randomItems(null));
		assertTrue(failure.getMessage().contains("finite item input"), failure.getMessage());
	}

	@Test
	void aPipelineHandoffIsRefusedAndLeftToItsStep() {
		@SuppressWarnings("unchecked")
		final TransferConvertBuffer<DataItem, ?> handoff = Mockito.mock(TransferConvertBuffer.class);
		final var failure = refusal(() -> LoadGeneratorBuilderImpl.randomItems(handoff));
		assertTrue(failure.getMessage().contains("pipeline handoff"), failure.getMessage());
		Mockito.verifyNoInteractions(handoff);
	}

	@Test
	void aManifestInputIsWrappedAndKeepsItsFields() {
		final Input<DataItem> manifest = new Input<>() {
			private boolean served;

			@Override
			public DataItem get() {
				return null;
			}

			@Override
			public int get(final java.util.List<DataItem> buffer, final int limit) {
				if (served) {
					return 0;
				}
				served = true;
				buffer.add(new IntegrityManifestDataItem("bkt", "dir/key", 5, null));
				return 1;
			}

			@Override
			public long skip(final long count) {
				return 0;
			}

			@Override
			public void reset() {}

			@Override
			public void close() {}
		};
		final var pick = assertInstanceOf(
						IntegrityManifestDataItem.class, LoadGeneratorBuilderImpl.randomItems(manifest).get());
		assertEquals("bkt", pick.bucket());
		assertEquals("dir/key", pick.name());
		assertNull(pick.versionId());
	}

	@Test
	void theSettingIsReadWhenSetAndOffWhenUnsetOrAbsent() {
		final Map<String, Object> schema = Map.of("randomItems", boolean.class, "shuffle", boolean.class);
		final Config on = new BasicConfig("-", schema);
		on.val("randomItems", true);
		assertTrue(RandomItemsConfig.enabled(on));

		final Config off = new BasicConfig("-", schema);
		off.val("randomItems", false);
		assertFalse(RandomItemsConfig.enabled(off));

		// Declared by the schema but never set, as configs built in code from the merged schema leave it.
		final Config unset = new BasicConfig("-", schema);
		unset.val("shuffle", false);
		assertFalse(RandomItemsConfig.enabled(unset));

		final Config absent = new BasicConfig("-", Map.of("shuffle", boolean.class));
		absent.val("shuffle", false);
		assertFalse(RandomItemsConfig.enabled(absent));
	}
}
