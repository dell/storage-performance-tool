package com.dell.spt.base.load.generator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dell.spt.base.config.IllegalConfigurationException;
import com.dell.spt.base.item.DataItem;
import com.dell.spt.base.item.DataItemFactoryImpl;
import com.dell.spt.base.item.TransferConvertBuffer;
import com.dell.spt.base.item.io.CsvItemInput;
import com.dell.spt.base.item.io.IntegrityManifestItemInput;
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

	@Test
	void aReadIsWrappedInARandomInput() {
		final var input = LoadGeneratorBuilderImpl.randomItems(items(), OpType.READ, false, false);
		final var random = assertInstanceOf(RandomItemInput.class, input);
		assertEquals(2, random.size());
	}

	@ParameterizedTest
	@EnumSource(value = OpType.class, names = "READ", mode = EnumSource.Mode.EXCLUDE)
	void anyOtherOperationIsRefused(final OpType opType) {
		final var failure = assertThrows(
						IllegalConfigurationException.class,
						() -> LoadGeneratorBuilderImpl.randomItems(items(), opType, false, false));
		assertTrue(failure.getMessage().contains("only for read"), failure.getMessage());
	}

	@Test
	void recycleIsRefused() {
		final var failure = assertThrows(
						IllegalConfigurationException.class,
						() -> LoadGeneratorBuilderImpl.randomItems(items(), OpType.READ, true, false));
		assertTrue(failure.getMessage().contains("recycle"), failure.getMessage());
	}

	@Test
	void shuffleIsRefused() {
		final var failure = assertThrows(
						IllegalConfigurationException.class,
						() -> LoadGeneratorBuilderImpl.randomItems(items(), OpType.READ, false, true));
		assertTrue(failure.getMessage().contains("shuffle"), failure.getMessage());
	}

	@Test
	void anEndlessOrMissingInputIsRefused() {
		final Input<DataItem> generated = Mockito.mock(NewItemInput.class);
		final var endless = assertThrows(
						IllegalConfigurationException.class,
						() -> LoadGeneratorBuilderImpl.randomItems(generated, OpType.READ, false, false));
		assertTrue(endless.getMessage().contains("finite item input"), endless.getMessage());
		final var missing = assertThrows(
						IllegalConfigurationException.class,
						() -> LoadGeneratorBuilderImpl.randomItems(null, OpType.READ, false, false));
		assertTrue(missing.getMessage().contains("finite item input"), missing.getMessage());
		Mockito.verifyNoInteractions(generated);
	}

	@Test
	void aPipelineHandoffIsRefused() {
		@SuppressWarnings("unchecked")
		final TransferConvertBuffer<DataItem, ?> handoff = Mockito.mock(TransferConvertBuffer.class);
		final var failure = assertThrows(
						IllegalConfigurationException.class,
						() -> LoadGeneratorBuilderImpl.randomItems(handoff, OpType.READ, false, false));
		assertTrue(failure.getMessage().contains("pipeline handoff"), failure.getMessage());
		Mockito.verifyNoInteractions(handoff);
	}

	@Test
	void anIntegrityManifestIsRefused() {
		final IntegrityManifestItemInput manifest = Mockito.mock(IntegrityManifestItemInput.class);
		@SuppressWarnings({"unchecked", "rawtypes"
		})
		final Input<DataItem> input = (Input) manifest;
		final var failure = assertThrows(
						IllegalConfigurationException.class,
						() -> LoadGeneratorBuilderImpl.randomItems(input, OpType.READ, false, false));
		assertTrue(failure.getMessage().contains("integrity manifest"), failure.getMessage());
		Mockito.verifyNoInteractions(manifest);
	}

	@Test
	void theSettingIsReadWhenPresentAndOffWhenAbsent() {
		final Map<String, Object> schema = Map.of("randomItems", boolean.class, "shuffle", boolean.class);
		final Config on = new BasicConfig("-", schema);
		on.val("randomItems", true);
		assertTrue(LoadGeneratorBuilderImpl.randomItemsFlag(on));

		final Config off = new BasicConfig("-", schema);
		off.val("randomItems", false);
		assertFalse(LoadGeneratorBuilderImpl.randomItemsFlag(off));

		final Config absent = new BasicConfig("-", Map.of("shuffle", boolean.class));
		absent.val("shuffle", false);
		assertFalse(LoadGeneratorBuilderImpl.randomItemsFlag(absent));
	}
}
