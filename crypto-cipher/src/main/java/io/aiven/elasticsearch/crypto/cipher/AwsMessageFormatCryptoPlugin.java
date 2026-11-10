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

import java.util.concurrent.TimeUnit;

import org.opensearch.common.crypto.CryptoHandler;
import org.opensearch.common.crypto.MasterKeyProvider;
import org.opensearch.plugins.CryptoPlugin;
import org.opensearch.plugins.Plugin;

import com.amazonaws.encryptionsdk.CryptoMaterialsManager;
import com.amazonaws.encryptionsdk.DefaultCryptoMaterialsManager;
import com.amazonaws.encryptionsdk.caching.CachingCryptoMaterialsManager;
import com.amazonaws.encryptionsdk.caching.LocalCryptoMaterialsCache;

/**
 * Encrypts repositories that set {@code crypto_settings} in the AWS Encryption SDK message format.
 * Core's crypto handler registry keeps one handler per {@code crypto_settings}, so every call creates a new one.
 */
public class AwsMessageFormatCryptoPlugin extends Plugin implements CryptoPlugin<MessageHeader, MessageHeader> {

    /**
     * Minutes that writes reuse a data key and reads keep unwrapped data keys. {@code 0} disables both, so every blob
     * gets its own data key and every read unwraps it.
     */
    static final String DATA_KEY_MAX_AGE_MINUTES_ENV = "AIVEN_CRYPTO_DATA_KEY_MAX_AGE_MINUTES";

    static final long DEFAULT_DATA_KEY_MAX_AGE_MINUTES = 60;

    /** Reads keep at most this many unwrapped data keys. */
    static final int DATA_KEY_CACHE_SIZE = 1000;

    @Override
    public CryptoHandler<MessageHeader, MessageHeader> getOrCreateCryptoHandler(final MasterKeyProvider keyProvider,
                                                                                final String keyProviderName,
                                                                                final String keyProviderType,
                                                                                final Runnable onClose) {
        return new AwsMessageFormatCryptoHandler(materialsManager(keyProvider, keyProviderName), onClose);
    }

    static CryptoMaterialsManager materialsManager(final MasterKeyProvider keyProvider, final String keyProviderName) {
        return materialsManager(keyProvider, keyProviderName, dataKeyMaxAgeMinutes(System.getenv(DATA_KEY_MAX_AGE_MINUTES_ENV)));
    }

    static CryptoMaterialsManager materialsManager(final MasterKeyProvider keyProvider,
                                                   final String keyProviderName,
                                                   final long dataKeyMaxAgeMinutes) {
        final var masterKey = new CryptoMasterKey(keyProvider, keyProviderName);
        if (dataKeyMaxAgeMinutes == 0) {
            return new DefaultCryptoMaterialsManager(masterKey);
        }
        return CachingCryptoMaterialsManager.newBuilder()
            .withMasterKeyProvider(masterKey)
            .withCache(new LocalCryptoMaterialsCache(DATA_KEY_CACHE_SIZE))
            .withMaxAge(dataKeyMaxAgeMinutes, TimeUnit.MINUTES)
            .build();
    }

    static long dataKeyMaxAgeMinutes(final String value) {
        if (value == null || value.isBlank()) {
            return DEFAULT_DATA_KEY_MAX_AGE_MINUTES;
        }
        try {
            final var minutes = Long.parseLong(value.strip());
            if (minutes >= 0) {
                return minutes;
            }
        } catch (final NumberFormatException e) {
            throw invalidDataKeyMaxAge(value, e);
        }
        throw invalidDataKeyMaxAge(value, null);
    }

    private static IllegalArgumentException invalidDataKeyMaxAge(final String value, final Exception cause) {
        return new IllegalArgumentException(
            DATA_KEY_MAX_AGE_MINUTES_ENV + " must be a whole number of minutes, 0 or more, got [" + value + "]", cause);
    }
}
