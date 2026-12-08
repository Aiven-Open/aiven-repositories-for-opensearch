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

import javax.crypto.spec.SecretKeySpec;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.security.Security;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Collectors;

import org.opensearch.cluster.metadata.RepositoryMetadata;
import org.opensearch.cluster.service.ClusterApplierService;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.blobstore.BlobContainer;
import org.opensearch.common.collect.Tuple;
import org.opensearch.common.crypto.CryptoHandler;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.indices.recovery.RecoverySettings;
import org.opensearch.repositories.RepositoryException;

import io.aiven.elasticsearch.repositories.BlobStoreRepository;
import io.aiven.elasticsearch.repositories.CommonSettings;
import io.aiven.elasticsearch.repositories.RepositoryStorageIOProvider;
import io.aiven.elasticsearch.repositories.io.CryptoIOProvider;

import com.google.cloud.storage.Storage;
import org.bouncycastle.jcajce.provider.BouncyCastleFipsProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static io.aiven.elasticsearch.repositories.RepositoryStorageIOProvider.REPOSITORY_METADATA_FILE_NAME;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class BlobStoreRepositoryV2Test {

    private static final String BASE_PATH = "base/";

    private static final String SHARD_PATH = BASE_PATH + "indices/index/0/";

    private static final CryptoIOProvider REPOSITORY_KEY_CRYPTO =
        new CryptoIOProvider(new SecretKeySpec(randomBytes(32), "AES"), 8192);

    private static final byte[] BEFORE = randomBytes(1000);

    private static final byte[] AFTER = randomBytes(2 * CryptoSettingsBlobIdentityTest.FRAME_LENGTH + 77);

    private static final int[] RANGE = {CryptoSettingsBlobIdentityTest.FRAME_LENGTH - 3, 40};

    private final Map<String, byte[]> bucket = new HashMap<>();

    @BeforeAll
    static void setUpCrypto() throws Exception {
        Security.addProvider(new BouncyCastleFipsProvider());
        CryptoSettingsBlobIdentityTest.generateKeys();
    }

    @Test
    void format1ReadsAndWritesVersion1() throws IOException {
        writeVersion1Blob();
        final var container = blobContainer(1);

        assertReads(container, "before", BEFORE);
        container.writeBlob("after", new ByteArrayInputStream(AFTER), AFTER.length, true);

        try (final var in = REPOSITORY_KEY_CRYPTO.decryptAndDecompress(new ByteArrayInputStream(bucket.get(BASE_PATH + "after")))) {
            assertArrayEquals(AFTER, in.readAllBytes());
        }
        assertReads(container, "after", AFTER);
    }

    @Test
    void format2ReadsVersion1AndWritesFormatV2() throws IOException {
        writeVersion1Blob();
        final var container = blobContainer(2);

        assertReads(container, "before", BEFORE);
        container.writeBlob("after", new ByteArrayInputStream(AFTER), AFTER.length, true);

        try (final var in = AivenBlobContainerV2Test.newNodeCryptoHandler()
            .createDecryptingStream(new ByteArrayInputStream(bucket.get(BASE_PATH + "after")))) {
            assertArrayEquals(AFTER, in.readAllBytes());
        }
        assertReads(container, "after", AFTER);
        assertEquals(
            Map.of("before", (long) bucket.get(BASE_PATH + "before").length, "after", (long) AFTER.length),
            container.listBlobs().entrySet().stream()
                .filter(e -> !e.getKey().equals(REPOSITORY_METADATA_FILE_NAME))
                .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().length())));
    }

    @Test
    void format2WritesFormatV2WithoutRepositoryMetadataOnEmptyPath() throws IOException {
        final var container = blobContainer(2);

        container.writeBlob("after", new ByteArrayInputStream(AFTER), AFTER.length, true);

        assertFalse(bucket.containsKey(BASE_PATH + REPOSITORY_METADATA_FILE_NAME));
        assertArrayEquals(new byte[] {0x02, 0x04, 0x78}, Arrays.copyOf(bucket.get(BASE_PATH + "after"), 3));
        assertReads(container, "after", AFTER);
        assertEquals(AFTER.length, container.listBlobs().get("after").length());
    }

    @Test
    void format1ReadsFormatV2() throws IOException {
        writeVersion1Blob();
        blobContainer(2).writeBlob("after", new ByteArrayInputStream(AFTER), AFTER.length, true);

        final var container = blobContainer(1);

        assertReads(container, "before", BEFORE);
        assertReads(container, "after", AFTER);
    }

    @Test
    void formatChangesOnlyTheWriteFormatWhenSwitchedTo1AndBackTo2() throws IOException {
        final var firstOn = shardContainer(repository(2, false));
        firstOn.writeBlob("first-on", new ByteArrayInputStream(AFTER), AFTER.length, true);
        assertFalse(bucket.containsKey(BASE_PATH + REPOSITORY_METADATA_FILE_NAME));

        final var off = shardContainer(repository(1, false));
        assertReads(off, "first-on", AFTER);
        off.writeBlob("off", new ByteArrayInputStream(BEFORE), BEFORE.length, true);
        try (final var in = REPOSITORY_KEY_CRYPTO.decryptAndDecompress(new ByteArrayInputStream(bucket.get(SHARD_PATH + "off")))) {
            assertArrayEquals(BEFORE, in.readAllBytes());
        }

        final var secondOn = shardContainer(repository(2, false));
        assertReads(secondOn, "first-on", AFTER);
        assertReads(secondOn, "off", BEFORE);
        secondOn.writeBlob("second-on", new ByteArrayInputStream(AFTER), AFTER.length, true);
        assertArrayEquals(new byte[] {0x02, 0x04, 0x78}, Arrays.copyOf(bucket.get(SHARD_PATH + "second-on"), 3));

        final var offAgain = shardContainer(repository(1, false));
        assertReads(offAgain, "first-on", AFTER);
        assertReads(offAgain, "off", BEFORE);
        assertReads(offAgain, "second-on", AFTER);
    }

    @Test
    void readonlyFormat1RepositoryReadsFormatV2WithoutCreatingRepositoryMetadata() throws IOException {
        shardContainer(repository(2, false)).writeBlob("on", new ByteArrayInputStream(AFTER), AFTER.length, true);

        assertReads(shardContainer(repository(1, true)), "on", AFTER);
        assertFalse(bucket.containsKey(BASE_PATH + REPOSITORY_METADATA_FILE_NAME));
    }

    @Test
    void repositoryRequiresKeyProviderNameWhateverTheFormat() {
        for (final var encryptionFormat : List.of(1, 2)) {
            final var base = Settings.builder()
                .put(CommonSettings.RepositorySettings.BASE_PATH.getKey(), "base")
                .put(CommonSettings.RepositorySettings.ENCRYPTION_FORMAT_VERSION.getKey(), encryptionFormat);
            for (final var settings : List.of(
                base.build(),
                Settings.builder().put(base.build()).put(CommonSettings.RepositorySettings.KEY_PROVIDER_NAME.getKey(), "").build())) {
                final var e = assertThrows(RepositoryException.class, () -> newRepository(settings));
                assertTrue(e.getMessage().contains("key_provider_name hasn't been defined"), e.getMessage());
            }
        }
    }

    @Test
    void systemRepositoryDoesNotRequireKeyProviderName() {
        assertTrue(newRepository(Settings.builder()
            .put(CommonSettings.RepositorySettings.BASE_PATH.getKey(), "base")
            .put(org.opensearch.repositories.blobstore.BlobStoreRepository.SYSTEM_REPOSITORY_SETTING.getKey(), true)
            .build()).isSystemRepository());
    }

    @Test
    void repositoryRefusesUnknownFormat() {
        for (final var encryptionFormat : List.of("0", "3", "true")) {
            assertThrows(IllegalArgumentException.class, () -> newRepository(Settings.builder()
                .put(CommonSettings.RepositorySettings.BASE_PATH.getKey(), "base")
                .put(CommonSettings.RepositorySettings.ENCRYPTION_FORMAT_VERSION.getKey(), encryptionFormat)
                .put(CommonSettings.RepositorySettings.KEY_PROVIDER_NAME.getKey(), CryptoSettingsBlobIdentityTest.KEY_PROVIDER_NAME)
                .build()), encryptionFormat);
        }
    }

    private void writeVersion1Blob() throws IOException {
        bucket.put(BASE_PATH + REPOSITORY_METADATA_FILE_NAME, new byte[0]);
        new InMemoryStorageIO(REPOSITORY_KEY_CRYPTO)
            .write(BASE_PATH + "before", new ByteArrayInputStream(BEFORE), BEFORE.length, true);
    }

    private static void assertReads(final BlobContainer container, final String name, final byte[] expected)
        throws IOException {
        try (final var in = container.readBlob(name)) {
            assertArrayEquals(expected, in.readAllBytes(), name);
        }
        final var position = Math.min(RANGE[0], expected.length - RANGE[1]);
        try (final var in = container.readBlob(name, position, RANGE[1])) {
            assertArrayEquals(Arrays.copyOfRange(expected, position, position + RANGE[1]), in.readAllBytes(), name + " range");
        }
    }

    private BlobContainer blobContainer(final int encryptionFormat) {
        final var repository = repository(encryptionFormat, false);
        return repository.blobStore().blobContainer(repository.basePath());
    }

    private static BlobContainer shardContainer(final BlobStoreRepository<?, ?> repository) {
        return repository.blobStore().blobContainer(repository.basePath().add("indices").add("index").add("0"));
    }

    private BlobStoreRepository<?, ?> repository(final int encryptionFormat, final boolean readonly) {
        final var repository = newRepository(Settings.builder()
            .put(CommonSettings.RepositorySettings.BASE_PATH.getKey(), "base")
            .put(CommonSettings.RepositorySettings.ENCRYPTION_FORMAT_VERSION.getKey(), encryptionFormat)
            .put(CommonSettings.RepositorySettings.KEY_PROVIDER_NAME.getKey(), CryptoSettingsBlobIdentityTest.KEY_PROVIDER_NAME)
            .put(org.opensearch.repositories.blobstore.BlobStoreRepository.READONLY_SETTING.getKey(), readonly)
            .build());
        repository.start();
        return repository;
    }

    private BlobStoreRepository<?, ?> newRepository(final Settings settings) {
        final var clusterService = mock(ClusterService.class);
        when(clusterService.getClusterApplierService()).thenReturn(mock(ClusterApplierService.class));
        when(clusterService.getSettings()).thenReturn(Settings.EMPTY);
        when(clusterService.getClusterSettings())
            .thenReturn(new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS));
        return new BlobStoreRepository<>(
            new RepositoryMetadata("repo", "aiven-gcs", settings),
            NamedXContentRegistry.EMPTY,
            clusterService,
            mock(RecoverySettings.class),
            new TestSettingsService());
    }

    private static byte[] randomBytes(final int length) {
        final var bytes = new byte[length];
        new Random(length).nextBytes(bytes);
        return bytes;
    }

    private final class TestSettingsService extends GcsSettingsProvider {

        @Override
        public RepositoryStorageIOProvider.StorageIO createStorageIO(final String basePath,
                                                                     final String repositoryName,
                                                                     final Settings repositorySettings,
                                                                     final boolean clear) {
            bucket.putIfAbsent(basePath + REPOSITORY_METADATA_FILE_NAME, new byte[0]);
            return new InMemoryStorageIO(REPOSITORY_KEY_CRYPTO);
        }

        @Override
        public RepositoryStorageIOProvider.StorageIO createStoredStorageIO(final String repositoryName,
                                                                           final Settings repositorySettings,
                                                                           final boolean clear) {
            return new InMemoryStorageIO(CryptoIOProvider.NO_OP_CRYPTO_PROVIDER);
        }

        @Override
        public RepositoryStorageIOProvider.StorageIO createRepositoryKeyStorageIO(final String basePath,
                                                                                  final String repositoryName,
                                                                                  final Settings repositorySettings) {
            return bucket.containsKey(basePath + REPOSITORY_METADATA_FILE_NAME)
                ? new InMemoryStorageIO(REPOSITORY_KEY_CRYPTO)
                : null;
        }

        @Override
        public CryptoHandler<?, ?> createCryptoHandler(final String repositoryName, final Settings repositorySettings) {
            return createCryptoHandler(
                CryptoSettingsBlobIdentityTest.keyPair, CommonSettings.RepositorySettings.KEY_PROVIDER_NAME.get(repositorySettings));
        }

        @Override
        protected Map<String, GcsClientSettings> getEffectiveClientSettings(final Settings settings) {
            return Map.of();
        }

        @Override
        protected RepositoryStorageIOProvider<Storage, GcsClientSettings> createRepositoryStorageIOProvider() {
            throw new UnsupportedOperationException();
        }
    }

    private final class InMemoryStorageIO implements RepositoryStorageIOProvider.StorageIO {

        private final CryptoIOProvider cryptoIOProvider;

        InMemoryStorageIO(final CryptoIOProvider cryptoIOProvider) {
            this.cryptoIOProvider = cryptoIOProvider;
        }

        @Override
        public boolean exists(final String blobName) {
            return bucket.containsKey(blobName);
        }

        @Override
        public InputStream read(final String blobName) throws IOException {
            return cryptoIOProvider.decryptAndDecompress(new ByteArrayInputStream(bucket.get(blobName)));
        }

        @Override
        public InputStream read(final String blobName, final long position, final long length) throws IOException {
            try (final var in = read(blobName)) {
                in.skipNBytes(position);
                return new ByteArrayInputStream(in.readNBytes(Math.toIntExact(length)));
            }
        }

        @Override
        public void write(final String blobName,
                          final InputStream inputStream,
                          final long blobSize,
                          final boolean failIfAlreadyExists) throws IOException {
            final var out = new ByteArrayOutputStream();
            cryptoIOProvider.compressAndEncrypt(inputStream, out);
            bucket.put(blobName, out.toByteArray());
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
            throw new UnsupportedOperationException();
        }

        @Override
        public Map<String, Long> listFiles(final String path, final String prefix) {
            return bucket.entrySet().stream()
                .filter(e -> e.getKey().startsWith(path + prefix) && e.getKey().indexOf('/', path.length()) < 0)
                .collect(Collectors.toMap(e -> e.getKey().substring(path.length()), e -> (long) e.getValue().length));
        }
    }
}
