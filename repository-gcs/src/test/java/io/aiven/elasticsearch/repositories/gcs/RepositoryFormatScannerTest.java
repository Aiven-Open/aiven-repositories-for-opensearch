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

package io.aiven.elasticsearch.repositories.gcs;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.security.Security;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

import org.opensearch.common.collect.Tuple;
import org.opensearch.common.crypto.CryptoHandler;
import org.opensearch.common.io.InputStreamContainer;
import org.opensearch.core.tasks.TaskCancelledException;

import io.aiven.elasticsearch.repositories.RepositoryFormatScanner;
import io.aiven.elasticsearch.repositories.RepositoryStorageIOProvider;

import org.bouncycastle.jcajce.provider.BouncyCastleFipsProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static io.aiven.elasticsearch.repositories.RepositoryStorageIOProvider.REPOSITORY_METADATA_FILE_NAME;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RepositoryFormatScannerTest {

    private static final String BASE_PATH = "base/";

    private static byte[] v1;

    private static byte[] v2;

    private final Map<String, byte[]> bucket = new TreeMap<>();

    @BeforeAll
    static void createBlobs() throws Exception {
        Security.addProvider(new BouncyCastleFipsProvider());
        CryptoSettingsBlobIdentityTest.generateKeys();
        v1 = new byte[1000];
        Arrays.fill(v1, (byte) 1);
        v2 = encrypt(AivenBlobContainerV2Test.newNodeCryptoHandler(), new byte[1000]);
    }

    @Test
    void countsBothFormatsInEveryFolderAndSkipsRepositoryMetadata() throws Exception {
        put(REPOSITORY_METADATA_FILE_NAME, v1);
        put("index-5", v2);
        put("snap-old.dat", v1);
        put("tiny", new byte[10]);
        put("indices/index/meta-a.dat", v2);
        put("indices/index/0/__old", v1);
        put("hash-0/indices/index/0/__new", v2);
        for (int i = 0; i < 3 * RepositoryFormatScanner.CONCURRENCY; i++) {
            put("hash-1/indices/index/1/__" + i, v2);
        }
        final var executor = Executors.newFixedThreadPool(4);
        try {
            final var result = RepositoryFormatScanner.scan(new Bucket(), BASE_PATH, executor, () -> false);

            assertTrue(result.repositoryMetadataPresent());
            assertEquals(3, result.v1Blobs());
            assertEquals(3 + 3 * RepositoryFormatScanner.CONCURRENCY, result.v2Blobs());
        } finally {
            executor.shutdown();
        }
    }

    @Test
    void reportsEmptyRepositoryWithoutRepositoryMetadata() throws Exception {
        final var result = RepositoryFormatScanner.scan(new Bucket(), BASE_PATH, Runnable::run, () -> false);

        assertFalse(result.repositoryMetadataPresent());
        assertEquals(0, result.blobsScanned());
    }

    @Test
    void stopsWhenCancelled() {
        put("index-5", v2);

        assertThrows(TaskCancelledException.class,
            () -> RepositoryFormatScanner.scan(new Bucket(), BASE_PATH, Runnable::run, () -> true));
    }

    private void put(final String name, final byte[] bytes) {
        bucket.put(BASE_PATH + name, bytes);
    }

    private static <T, U> byte[] encrypt(final CryptoHandler<T, U> handler, final byte[] plaintext) throws IOException {
        final var stream = new InputStreamContainer(new ByteArrayInputStream(plaintext), plaintext.length, 0);
        try (final var in = handler.createEncryptingStream(handler.initEncryptionMetadata(), stream).getInputStream()) {
            return in.readAllBytes();
        }
    }

    private final class Bucket implements RepositoryStorageIOProvider.StorageIO {

        @Override
        public boolean exists(final String blobName) {
            return bucket.containsKey(blobName);
        }

        @Override
        public InputStream read(final String blobName) {
            return new ByteArrayInputStream(bucket.get(blobName));
        }

        @Override
        public InputStream read(final String blobName, final long position, final long length) {
            final var bytes = bucket.get(blobName);
            final var from = (int) Math.min(position, bytes.length);
            return new ByteArrayInputStream(bytes, from, (int) Math.min(length, bytes.length - from));
        }

        @Override
        public void write(final String blobName, final InputStream inputStream, final long blobSize, final boolean failIfAlreadyExists) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Tuple<Integer, Long> deleteDirectories(final String path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void deleteFiles(final List<String> blobNames, final boolean ignoreIfNotExists) {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<String> listDirectories(final String path) {
            return bucket.keySet().stream()
                .filter(key -> key.startsWith(path) && key.indexOf('/', path.length()) > 0)
                .map(key -> key.substring(path.length(), key.indexOf('/', path.length())))
                .distinct()
                .collect(Collectors.toList());
        }

        @Override
        public Map<String, Long> listFiles(final String path, final String prefix) {
            return bucket.entrySet().stream()
                .filter(e -> e.getKey().startsWith(path + prefix) && e.getKey().indexOf('/', path.length()) < 0)
                .collect(Collectors.toMap(e -> e.getKey().substring(path.length()), e -> (long) e.getValue().length));
        }
    }
}
