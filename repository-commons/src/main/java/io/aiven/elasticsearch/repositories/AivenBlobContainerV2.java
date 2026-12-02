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
import java.io.InputStream;
import java.io.PushbackInputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.opensearch.cluster.metadata.CryptoMetadata;
import org.opensearch.common.blobstore.BlobContainer;
import org.opensearch.common.blobstore.BlobMetadata;
import org.opensearch.common.blobstore.BlobPath;
import org.opensearch.common.blobstore.DeleteResult;
import org.opensearch.common.cache.Cache;
import org.opensearch.common.cache.CacheBuilder;
import org.opensearch.common.crypto.CryptoHandler;
import org.opensearch.common.crypto.EncryptedHeaderContentSupplier;
import org.opensearch.common.util.io.IOUtils;

/**
 * Blob container whose base path holds blobs in both formats. Each read picks the format from the first bytes of
 * the blob.
 */
public class AivenBlobContainerV2 implements BlobContainer {

    // Blobs encrypted by core start with an AWS Encryption SDK message format version 2 header:
    // version 0x02, suite 0x0478, a 32-byte message id, an empty encryption context and one encrypted data key.
    // Blobs encrypted with the repository key start with a random 16-byte IV, so they match these 7 fixed bytes
    // with probability 2^-56.
    static final int HEADER_PREFIX_LENGTH = 39;

    // The length AwsMessageFormatCryptoHandler.loadEncryptionMetadata asks for.
    // Past the end of a short blob the buffer stays zero, as with core's header supplier.
    static final int HEADER_READ_LENGTH = 4096;

    // An entry holds a parsed message header of a few hundred bytes, so the cache stays around a few MiB.
    static final int HEADER_CACHE_SIZE = 10_000;

    private static final Object REPOSITORY_KEY_FORMAT = new Object();

    private final BlobContainer encryptedBlobContainer;

    private final BlobContainer storedBlobContainer;

    private final BlobContainer repositoryKeyBlobContainer;

    private final BlobContainer writeBlobContainer;

    private final CryptoHandler<?, ?> cryptoHandler;

    private final Function<BlobPath, BlobContainer> childContainers;

    /**
     * Per blob read by range or listed, its parsed header if core encrypted it, otherwise
     * {@link #REPOSITORY_KEY_FORMAT}.
     */
    private final Cache<HeaderKey, Object> headers;

    /**
     * @param encryptedBlobContainer     core encryption over {@code storedBlobContainer}
     * @param storedBlobContainer        the bytes as stored
     * @param repositoryKeyBlobContainer decrypts blobs with the key from {@code repository_metadata.json}
     * @param cryptoHandler              the handler of {@code encryptedBlobContainer}
     * @param childContainers            creates the container for a child path
     * @param headers                    the format of each blob read by range or listed, from {@link #newHeaderCache()},
     *                                   shared by all containers that use {@code cryptoHandler}
     */
    public AivenBlobContainerV2(final BlobContainer encryptedBlobContainer,
                                    final BlobContainer storedBlobContainer,
                                    final BlobContainer repositoryKeyBlobContainer,
                                    final BlobContainer writeBlobContainer,
                                    final CryptoHandler<?, ?> cryptoHandler,
                                    final Function<BlobPath, BlobContainer> childContainers,
                                    final Cache<HeaderKey, Object> headers) {
        this.encryptedBlobContainer = encryptedBlobContainer;
        this.storedBlobContainer = storedBlobContainer;
        this.repositoryKeyBlobContainer = repositoryKeyBlobContainer;
        this.writeBlobContainer = writeBlobContainer;
        this.cryptoHandler = cryptoHandler;
        this.childContainers = childContainers;
        this.headers = headers;
    }

    /**
     * Creates a cache of at most {@value #HEADER_CACHE_SIZE} blob headers, evicting the least recently used.
     */
    public static Cache<HeaderKey, Object> newHeaderCache() {
        return CacheBuilder.<HeaderKey, Object>builder().setMaximumWeight(HEADER_CACHE_SIZE).build();
    }

    @Override
    public BlobPath path() {
        return encryptedBlobContainer.path();
    }

    @Override
    public boolean blobExists(final String blobName) throws IOException {
        return encryptedBlobContainer.blobExists(blobName);
    }

    @Override
    public InputStream readBlob(final String blobName) throws IOException {
        final var in = new PushbackInputStream(storedBlobContainer.readBlob(blobName), HEADER_PREFIX_LENGTH);
        try {
            final byte[] prefix = in.readNBytes(HEADER_PREFIX_LENGTH);
            if (isFormatV2(prefix)) {
                in.unread(prefix);
                return cryptoHandler.createDecryptingStream(in);
            }
        } catch (final Exception e) {
            IOUtils.closeWhileHandlingException(in);
            throw e;
        }
        in.close();
        return repositoryKeyBlobContainer.readBlob(blobName);
    }

    @Override
    public InputStream readBlob(final String blobName, final long position, final long length) throws IOException {
        return readRange(cryptoHandler, blobName, position, length);
    }

    @SuppressWarnings("unchecked")
    private <T, U> InputStream readRange(final CryptoHandler<T, U> handler,
                                         final String blobName,
                                         final long position,
                                         final long length) throws IOException {
        final var header = header(handler, blobName);
        if (header == REPOSITORY_KEY_FORMAT) {
            return repositoryKeyBlobContainer.readBlob(blobName, position, length);
        }

        final var metadata = (U) header;
        final var rangedStream = handler.createDecryptingStreamOfRange(metadata, position, position + length - 1);
        final var adjustedPosition = rangedStream.getAdjustedRange()[0];
        final var adjustedLength = rangedStream.getAdjustedRange()[1] - adjustedPosition + 1;
        return rangedStream.getDecryptedStreamProvider()
            .apply(storedBlobContainer.readBlob(blobName, adjustedPosition, adjustedLength));
    }

    private Object header(final CryptoHandler<?, ?> handler, final String blobName) throws IOException {
        try {
            return headers.computeIfAbsent(headerKey(blobName), key -> loadHeader(handler, blobName));
        } catch (final ExecutionException e) {
            if (e.getCause() instanceof IOException cause) {
                throw cause;
            }
            throw new IOException("Failed to read the header of " + blobName, e.getCause());
        }
    }

    private Object loadHeader(final CryptoHandler<?, ?> handler, final String blobName) throws IOException {
        final var header = new byte[HEADER_READ_LENGTH];
        final int read;
        try (final var in = storedBlobContainer.readBlob(blobName, 0, HEADER_READ_LENGTH)) {
            read = in.readNBytes(header, 0, HEADER_READ_LENGTH);
        }
        if (read < HEADER_PREFIX_LENGTH || !isFormatV2(header)) {
            return REPOSITORY_KEY_FORMAT;
        }
        return handler.loadEncryptionMetadata((start, end) -> start == 0 && end == header.length - 1
            ? header
            : headerSupplier(blobName).supply(start, end));
    }

    private HeaderKey headerKey(final String blobName) {
        return new HeaderKey(path(), blobName);
    }

    /**
     * Identifies a blob in the header cache.
     */
    public record HeaderKey(BlobPath path, String blobName) {
    }

    @Override
    public long readBlobPreferredLength() {
        return encryptedBlobContainer.readBlobPreferredLength();
    }

    @Override
    public void writeBlob(final String blobName,
                          final InputStream inputStream,
                          final long blobSize,
                          final boolean failIfAlreadyExists) throws IOException {
        writeBlobContainer.writeBlob(blobName, inputStream, blobSize, failIfAlreadyExists);
        headers.invalidate(headerKey(blobName));
    }

    @Override
    public void writeBlobWithMetadata(final String blobName,
                                      final InputStream inputStream,
                                      final long blobSize,
                                      final boolean failIfAlreadyExists,
                                      final Map<String, String> metadata) throws IOException {
        writeBlobContainer.writeBlobWithMetadata(blobName, inputStream, blobSize, failIfAlreadyExists, metadata);
        headers.invalidate(headerKey(blobName));
    }

    @Override
    public void writeBlobWithMetadata(final String blobName,
                                      final InputStream inputStream,
                                      final long blobSize,
                                      final boolean failIfAlreadyExists,
                                      final Map<String, String> metadata,
                                      final CryptoMetadata cryptoMetadata) throws IOException {
        writeBlobContainer.writeBlobWithMetadata(
            blobName, inputStream, blobSize, failIfAlreadyExists, metadata, cryptoMetadata);
        headers.invalidate(headerKey(blobName));
    }

    @Override
    public void writeBlobAtomic(final String blobName,
                                final InputStream inputStream,
                                final long blobSize,
                                final boolean failIfAlreadyExists) throws IOException {
        writeBlobContainer.writeBlobAtomic(blobName, inputStream, blobSize, failIfAlreadyExists);
        headers.invalidate(headerKey(blobName));
    }

    // Headers of the deleted blobs stay cached until evicted. A blob only comes back through a write, which
    // invalidates its header.
    @Override
    public DeleteResult delete() throws IOException {
        return encryptedBlobContainer.delete();
    }

    @Override
    public void deleteBlobsIgnoringIfNotExists(final List<String> blobNames) throws IOException {
        encryptedBlobContainer.deleteBlobsIgnoringIfNotExists(blobNames);
        blobNames.forEach(blobName -> headers.invalidate(headerKey(blobName)));
    }

    @Override
    public Map<String, BlobMetadata> listBlobs() throws IOException {
        return listBlobsByPrefix("");
    }

    @Override
    public Map<String, BlobMetadata> listBlobsByPrefix(final String blobNamePrefix) throws IOException {
        return storedBlobContainer.listBlobsByPrefix(blobNamePrefix).values().stream()
            .collect(Collectors.toMap(BlobMetadata::name, this::blobMetadata));
    }

    @Override
    public Map<String, BlobContainer> children() throws IOException {
        return storedBlobContainer.children().keySet().stream()
            .collect(Collectors.toMap(Function.identity(), name -> childContainers.apply(path().add(name))));
    }

    private BlobMetadata blobMetadata(final BlobMetadata stored) {
        return new BlobMetadata() {
            @Override
            public String name() {
                return stored.name();
            }

            @Override
            public long length() {
                try {
                    return plaintextLength(cryptoHandler, stored);
                } catch (final IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        };
    }

    @SuppressWarnings("unchecked")
    private <T, U> long plaintextLength(final CryptoHandler<T, U> handler, final BlobMetadata stored) throws IOException {
        final var header = header(handler, stored.name());
        if (header == REPOSITORY_KEY_FORMAT) {
            // The plaintext length of a blob encrypted with the repository key is only known after
            // decompressing all of it.
            return stored.length();
        }
        return handler.estimateDecryptedLength((U) header, stored.length());
    }

    private EncryptedHeaderContentSupplier headerSupplier(final String blobName) {
        return (start, end) -> {
            final var length = Math.toIntExact(end - start + 1);
            final var header = new byte[length];
            try (final var in = storedBlobContainer.readBlob(blobName, start, length)) {
                in.readNBytes(header, 0, length);
            }
            return header;
        };
    }

    private static boolean isFormatV2(final byte[] prefix) {
        if (prefix.length < HEADER_PREFIX_LENGTH) {
            return false;
        }
        final var header = ByteBuffer.wrap(prefix);
        return header.get(0) == 0x02
            && header.getShort(1) == 0x0478
            && header.getInt(35) == 1;
    }
}
