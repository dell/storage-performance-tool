package com.dell.spt.storage.driver.coop.netty;

import java.security.GeneralSecurityException;
import java.security.Provider;
import java.security.SecureRandom;
import org.bouncycastle.jcajce.util.DefaultJcaJceHelper;
import org.bouncycastle.jcajce.util.JcaJceHelper;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.jsse.provider.BouncyCastleJsseProvider;
import org.bouncycastle.tls.crypto.impl.TlsAEADCipherImpl;
import org.bouncycastle.tls.crypto.impl.jcajce.JcaTlsCrypto;
import org.bouncycastle.tls.crypto.impl.jcajce.JcaTlsCryptoProvider;
import org.bouncycastle.tls.crypto.impl.jcajce.JceAEADCipherImpl;

/**
 * Builds the Bouncy Castle JSSE provider (BCJSSE) that SPT uses for post-quantum TLS.
 *
 * <p>Bouncy Castle does the TLS protocol and the key exchange (ML-KEM included), while the record
 * encryption's AEAD ciphers (AES-GCM) come from the JVM's own JCE providers, such as SunJCE with its
 * AES-NI and GHASH intrinsics. Bouncy Castle's pure-Java AES-GCM costs several times more CPU per byte.
 * Nothing is registered JVM-wide.
 *
 * <p>{@link NettyStorageDriverBase} reaches this class only when it needs BCJSSE, so the driver loads
 * when the Bouncy Castle classes are absent; this class then fails with a {@link LinkageError}.
 */
final class BouncyCastleJsseFactory {

	private BouncyCastleJsseFactory() {}

	/** A new BCJSSE provider over Bouncy Castle's JCE provider, with the JVM's AEAD ciphers. */
	static Provider newSplitAeadProvider() {
		return new BouncyCastleJsseProvider(false, new SplitAeadTlsCryptoProvider(new BouncyCastleProvider()));
	}

	/** A TLS crypto provider whose ciphers and keys come from {@code jceProvider}, except the AEAD ciphers. */
	static final class SplitAeadTlsCryptoProvider extends JcaTlsCryptoProvider {

		private final JcaJceHelper aeadHelper = new DefaultJcaJceHelper();

		SplitAeadTlsCryptoProvider(final Provider jceProvider) {
			setProvider(jceProvider);
		}

		@Override
		public JcaTlsCrypto create(final SecureRandom random, final SecureRandom nonceRandom) {
			return new SplitAeadTlsCrypto(getHelper(), getAltHelper(), aeadHelper, random, nonceRandom);
		}
	}

	/** Bouncy Castle TLS crypto whose AEAD ciphers come from the JVM's providers when they have one. */
	static final class SplitAeadTlsCrypto extends JcaTlsCrypto {

		private final JcaJceHelper aeadHelper;

		SplitAeadTlsCrypto(
						final JcaJceHelper helper,
						final JcaJceHelper altHelper,
						final JcaJceHelper aeadHelper,
						final SecureRandom random,
						final SecureRandom nonceRandom) {
			super(helper, altHelper, random, nonceRandom);
			this.aeadHelper = aeadHelper;
		}

		@Override
		protected TlsAEADCipherImpl createAEADCipher(
						final String cipherName, final String algorithm, final int keySize, final boolean isEncrypting)
						throws GeneralSecurityException {
			try {
				return new JceAEADCipherImpl(this, aeadHelper, cipherName, algorithm, keySize, isEncrypting);
			} catch (final GeneralSecurityException e) {
				// No JVM provider has this cipher: keep Bouncy Castle's own
				return super.createAEADCipher(cipherName, algorithm, keySize, isEncrypting);
			}
		}
	}
}
