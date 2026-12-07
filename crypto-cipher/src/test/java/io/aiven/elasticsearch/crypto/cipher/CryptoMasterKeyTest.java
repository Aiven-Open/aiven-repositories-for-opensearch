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

import javax.crypto.Cipher;
import javax.crypto.spec.OAEPParameterSpec;
import javax.crypto.spec.PSource;

import java.nio.charset.StandardCharsets;
import java.security.spec.MGF1ParameterSpec;
import java.util.List;
import java.util.Map;

import org.opensearch.common.crypto.DataKeyPair;
import org.opensearch.common.crypto.MasterKeyProvider;

import com.amazonaws.encryptionsdk.model.KeyBlob;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static io.aiven.elasticsearch.crypto.cipher.AwsMessageFormatCryptoHandler.ALGORITHM;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class CryptoMasterKeyTest extends CipherTestSupport {

    @ParameterizedTest
    @ValueSource(ints = {16, 24, 31, 33})
    void rejectsWrongLengthAfterRsaUnwrap(final int length) throws Exception {
        final var provider = keyProvider();
        final var cipher = Cipher.getInstance("RSA/ECB/OAEPPadding", "BCFIPS");
        cipher.init(Cipher.ENCRYPT_MODE, keyPair.getPublic(),
            new OAEPParameterSpec("SHA-256", "MGF1", MGF1ParameterSpec.SHA256, PSource.PSpecified.DEFAULT));
        final var wrapped = new KeyBlob(KEY_PROVIDER_NAME, provider.getKeyId().getBytes(StandardCharsets.UTF_8),
            cipher.doFinal(new byte[length]));

        final var masterKey = new CryptoMasterKey(provider, KEY_PROVIDER_NAME);
        assertThrows(IllegalArgumentException.class, () -> masterKey.decryptDataKey(ALGORITHM, List.of(wrapped), Map.of()));
    }

    @ParameterizedTest
    @ValueSource(ints = {16, 24, 31, 33})
    void rejectsWrongLengthFromGenerator(final int length) {
        final var provider = mock(MasterKeyProvider.class);
        when(provider.getKeyId()).thenReturn("key");
        when(provider.generateDataPair()).thenReturn(new DataKeyPair(new byte[length], new byte[]{1}));
        final var masterKey = new CryptoMasterKey(provider, KEY_PROVIDER_NAME);

        assertThrows(IllegalArgumentException.class, () -> masterKey.generateDataKey(ALGORITHM, Map.of()));
    }
}
