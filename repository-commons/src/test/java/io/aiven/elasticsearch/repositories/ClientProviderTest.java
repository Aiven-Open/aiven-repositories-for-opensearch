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

package io.aiven.elasticsearch.repositories;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;

import org.opensearch.common.settings.Settings;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ClientProviderTest extends RsaKeyAwareTest {

    private static final Settings REPOSITORY_SETTINGS = Settings.builder().put("base_path", "a").build();

    private static final Keys BROKEN_KEYS =
        new Keys("not a key".getBytes(StandardCharsets.UTF_8), "not a key".getBytes(StandardCharsets.UTF_8));

    @Test
    void reportsTheSameErrorOnEveryCallWhileTheKeysAreBroken() throws IOException {
        final var provider = new TestClientProvider();

        final var first = assertThrows(IllegalArgumentException.class,
            () -> provider.buildClientIfNeeded(BROKEN_KEYS, REPOSITORY_SETTINGS));
        final var second = assertThrows(IllegalArgumentException.class,
            () -> provider.buildClientIfNeeded(BROKEN_KEYS, REPOSITORY_SETTINGS));

        assertEquals(first.getMessage(), second.getMessage());
        assertEquals(0, provider.built);
        provider.buildClientIfNeeded(validKeys(), REPOSITORY_SETTINGS);
        assertEquals(1, provider.built);
    }

    @Test
    void keepsTheCurrentClientWhenNewSettingsComeWithBrokenKeys() throws IOException {
        final var provider = new TestClientProvider();
        final var client = provider.buildClientIfNeeded(validKeys(), REPOSITORY_SETTINGS).v2();
        final var changed = Settings.builder().put("base_path", "b").build();

        assertThrows(IllegalArgumentException.class, () -> provider.buildClientIfNeeded(BROKEN_KEYS, changed));

        assertEquals(0, provider.closed);
        assertSame(client, provider.buildClientIfNeeded(validKeys(), REPOSITORY_SETTINGS).v2());
    }

    private static Keys validKeys() throws IOException {
        return new Keys(Files.readAllBytes(publicKeyPem), Files.readAllBytes(privateKeyPem));
    }

    private record Keys(byte[] publicKey, byte[] privateKey) implements CommonSettings.ClientSettings {
    }

    private static final class TestClientProvider extends ClientProvider<Object, Keys> {

        private int built;

        private int closed;

        @Override
        protected Object buildClient(final Keys clientSettings, final Settings repositorySettings) {
            built++;
            return new Object();
        }

        @Override
        protected void closeClient() {
            closed++;
        }
    }
}
