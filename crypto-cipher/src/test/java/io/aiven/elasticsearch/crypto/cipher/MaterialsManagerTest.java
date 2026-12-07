/*
 * Copyright 2026 Aiven Oy
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.aiven.elasticsearch.crypto.cipher;

import java.io.IOException;
import java.security.Security;
import java.util.Arrays;
import java.util.List;

import org.opensearch.common.crypto.MasterKeyProvider;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class MaterialsManagerTest extends CipherTestSupport {

    @Test
    void bouncyCastleIsNotBundled() {
        assertThrows(ClassNotFoundException.class, () -> Class.forName("org.bouncycastle.jce.provider.BouncyCastleProvider"));
        assertNotNull(Security.getProvider("BCFIPS"));
        if (Boolean.getBoolean(BCFIPS_PROPERTY)) {
            assertEquals("BCFIPS", Security.getProviders()[0].getName());
        } else {
            assertNotEquals("BCFIPS", Security.getProviders()[0].getName());
        }
    }

    @Test
    void formatV2CryptoUsesBcFipsWhateverTheProviderOrder() throws IOException {
        final var handler = handler(SMALL_FRAME_LENGTH);
        final var plaintext = randomBytes(3 * SMALL_FRAME_LENGTH + 1);

        assertArrayEquals(plaintext, decrypt(handler, encrypt(handler, plaintext)));
        assertEquals("BCFIPS", MessageFormat.GCM.get().getProvider().getName());
        assertEquals("BCFIPS", MessageFormat.HMAC.get().getProvider().getName());
    }

    @Test
    void blobsShareOneDataKeyButNotTheirCiphertextAndReadsUnwrapItOnce() throws IOException {
        final var provider = mock(MasterKeyProvider.class, delegatesTo(keyProvider()));
        final var handler = new AwsMessageFormatCryptoHandler(AwsMessageFormatCryptoPlugin.materialsManager(
            provider, KEY_PROVIDER_NAME, AwsMessageFormatCryptoPlugin.DEFAULT_DATA_KEY_MAX_AGE_MINUTES), () -> { });
        final var plaintext = randomBytes(100);
        final var first = encrypt(handler, plaintext);
        final var second = encrypt(handler, plaintext);
        verify(provider).generateDataPair();
        assertFalse(Arrays.equals(first, second));

        assertArrayEquals(plaintext, decrypt(handler, first));
        assertArrayEquals(plaintext, decrypt(handler, second));
        verify(provider).decryptKey(any(byte[].class));
    }

    @Test
    void zeroMaxAgeGivesEveryBlobItsOwnDataKeyAndUnwrapsOnEveryRead() throws IOException {
        final var provider = mock(MasterKeyProvider.class, delegatesTo(keyProvider()));
        final var handler = new AwsMessageFormatCryptoHandler(
            AwsMessageFormatCryptoPlugin.materialsManager(provider, KEY_PROVIDER_NAME, 0), () -> { });
        final var plaintext = randomBytes(100);
        final var ciphertext = encrypt(handler, plaintext);
        encrypt(handler, plaintext);
        verify(provider, times(2)).generateDataPair();

        assertArrayEquals(plaintext, decrypt(handler, ciphertext));
        assertArrayEquals(plaintext, decrypt(handler, ciphertext));
        verify(provider, times(2)).decryptKey(any(byte[].class));
    }

    @Test
    void maxAgeComesFromEnvironmentValue() {
        assertEquals(60, AwsMessageFormatCryptoPlugin.dataKeyMaxAgeMinutes(null));
        assertEquals(60, AwsMessageFormatCryptoPlugin.dataKeyMaxAgeMinutes(" "));
        assertEquals(15, AwsMessageFormatCryptoPlugin.dataKeyMaxAgeMinutes(" 15 "));
        assertEquals(0, AwsMessageFormatCryptoPlugin.dataKeyMaxAgeMinutes("0"));
        for (final var invalid : List.of("-1", "1.5", "60m", "abc")) {
            final var e = assertThrows(IllegalArgumentException.class, () -> AwsMessageFormatCryptoPlugin.dataKeyMaxAgeMinutes(invalid));
            assertTrue(e.getMessage().contains(AwsMessageFormatCryptoPlugin.DATA_KEY_MAX_AGE_MINUTES_ENV), e.getMessage());
        }
    }
}
