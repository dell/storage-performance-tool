package com.dell.spt.base.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import org.junit.jupiter.api.Test;

/** A refusal's public message is opt-in, and found through the wrappers a failed start adds. */
class IllegalConfigurationExceptionTest {

	private static final String PUBLIC = "storage.net.ssl.provider=OPENSSL is not supported; use storage.net.ssl.provider=JDK";

	@Test
	void aRefusalMadeWithoutTheFactoryHasNoPublicMessage() {
		assertNull(new IllegalConfigurationException("Endpoint \"user:secret@10.0.0.1:9000\" is refused").publicMessage());
		assertNull(new IllegalConfigurationException("refused", new RuntimeException()).publicMessage());
		assertNull(IllegalConfigurationException.findPublic(new IllegalConfigurationException("refused")));
	}

	@Test
	void theFactoryKeepsTheLogMessageAndTheCauseApartFromThePublicMessage() {
		final var cause = new RuntimeException("native: /usr/lib/libnetty.so");
		final var refusal = IllegalConfigurationException.publicFailure("log text: /usr/lib/libnetty.so", PUBLIC, cause);
		assertEquals("log text: /usr/lib/libnetty.so", refusal.getMessage());
		assertEquals(PUBLIC, refusal.publicMessage());
		assertSame(cause, refusal.getCause());
		final var same = IllegalConfigurationException.publicFailure(PUBLIC);
		assertEquals(PUBLIC, same.getMessage());
		assertEquals(PUBLIC, same.publicMessage());
	}

	@Test
	void aDirectRefusalIsFound() {
		final var refusal = IllegalConfigurationException.publicFailure(PUBLIC);
		assertSame(refusal, IllegalConfigurationException.findPublic(refusal));
	}

	@Test
	void aRefusalTwoWrappersDownIsFound() {
		final var refusal = IllegalConfigurationException.publicFailure(PUBLIC);
		final var wrapped = new IllegalStateException(
						"remote", new IllegalStateException("Failed to initialize the storage driver", refusal));
		assertSame(refusal, IllegalConfigurationException.findPublic(wrapped));
	}

	@Test
	void theFirstRefusalWithAPublicMessageWinsOverAnUnvettedOneAbove() {
		final var vetted = IllegalConfigurationException.publicFailure(PUBLIC);
		final var unvetted = new IllegalConfigurationException("Failed to build the SSL context", vetted);
		assertSame(vetted, IllegalConfigurationException.findPublic(new IllegalStateException(unvetted)));
	}

	@Test
	void aChainWithoutARefusalHasNone() {
		assertNull(IllegalConfigurationException.findPublic(null));
		assertNull(IllegalConfigurationException.findPublic(
						new IllegalStateException("Failed to initialize the storage driver", new RuntimeException("boom"))));
	}

	@Test
	void aCyclicChainEnds() {
		final var first = new IllegalStateException("first");
		final var second = new IllegalStateException("second", first);
		first.initCause(second);
		assertNull(IllegalConfigurationException.findPublic(first));
	}

	@Test
	void aBlankPublicMessageIsNone() {
		final var blank = IllegalConfigurationException.publicFailure("log", " \t", null);
		final var empty = IllegalConfigurationException.publicFailure("log", "", null);
		final var none = IllegalConfigurationException.publicFailure("log", null, null);
		assertNull(IllegalConfigurationException.findPublic(blank));
		assertNull(IllegalConfigurationException.findPublic(empty));
		assertNull(IllegalConfigurationException.findPublic(none));
		final var below = IllegalConfigurationException.publicFailure(PUBLIC);
		assertSame(below, IllegalConfigurationException.findPublic(
						IllegalConfigurationException.publicFailure("log", " ", below)));
	}

	@Test
	void thePublicMessageCrossesSerializationAsAWorkerSendsIt() throws Exception {
		final var refusal = new IllegalStateException(
						"Failed to initialize the storage driver", IllegalConfigurationException.publicFailure(PUBLIC));
		final var bytes = new ByteArrayOutputStream();
		try (final var out = new ObjectOutputStream(bytes)) {
			out.writeObject(refusal);
		}
		final Object read;
		try (final var in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
			read = in.readObject();
		}
		assertEquals(PUBLIC, IllegalConfigurationException.findPublic((Throwable) read).publicMessage());
	}

	@Test
	void theSerialVersionIsTheOneOfTheClassBeforeItHadAPublicMessage() {
		// So that a node of the release before reads it, and this one reads that node's refusals
		assertEquals(
						-2398217917637061225L,
						ObjectStreamClass.lookup(IllegalConfigurationException.class).getSerialVersionUID());
	}
}
