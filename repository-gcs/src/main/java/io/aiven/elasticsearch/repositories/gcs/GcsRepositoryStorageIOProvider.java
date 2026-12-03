/*
 * Copyright 2020 Aiven Oy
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

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.WritableByteChannel;
import java.nio.file.FileAlreadyExistsException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

import org.opensearch.ExceptionsHelper;
import org.opensearch.common.blobstore.BlobStoreException;
import org.opensearch.common.collect.Tuple;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;

import io.aiven.elasticsearch.repositories.CommonSettings;
import io.aiven.elasticsearch.repositories.Permissions;
import io.aiven.elasticsearch.repositories.RepositoryStorageIOProvider;
import io.aiven.elasticsearch.repositories.io.CryptoIOProvider;

import com.google.cloud.BatchResult;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.io.ByteStreams;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static java.net.HttpURLConnection.HTTP_GONE;
import static java.net.HttpURLConnection.HTTP_PRECON_FAILED;

public class GcsRepositoryStorageIOProvider
        extends RepositoryStorageIOProvider<Storage, GcsClientSettings> {

    public static final Setting<String> BUCKET_NAME =
            Setting.simpleString(
                    "bucket_name",
                    Setting.Property.NodeScope,
                    Setting.Property.Dynamic);

    private static final Logger LOGGER = LoggerFactory.getLogger(GcsRepositoryStorageIOProvider.class);

    private final GcsClientProvider gcsClientProvider;

    public GcsRepositoryStorageIOProvider() {
        this(new GcsClientProvider());
    }

    private GcsRepositoryStorageIOProvider(final GcsClientProvider gcsClientProvider) {
        super(gcsClientProvider);
        this.gcsClientProvider = gcsClientProvider;
    }

    @Override
    protected StorageIO createStorageIOFor(final Storage storage,
                                           final Settings repositorySettings,
                                           final CryptoIOProvider cryptoIOProvider) {
        CommonSettings.RepositorySettings.checkSettings(
                GcsRepositoryPlugin.REPOSITORY_TYPE, BUCKET_NAME, repositorySettings);
        final var bucketName = BUCKET_NAME.get(repositorySettings);
        return new GcsStorageIO(storage, bucketName, cryptoIOProvider, gcsClientProvider.writeBufferSize());
    }

    public static class GcsStorageIO implements StorageIO {

        /**
         * SDK read buffer. A read is one GET whatever this size is, so it only stages bytes for the caller. It stays
         * below half of the smallest G1 region (1 MiB), so it is never a humongous allocation.
         */
        static final int READ_BUFFER_SIZE = 256 * 1024;

        private final Storage storage;

        private final String bucketName;

        private final CryptoIOProvider cryptoIOProvider;

        private final int writeBufferSize;

        public GcsStorageIO(final Storage storage, final String bucketName, final CryptoIOProvider cryptoIOProvider) {
            this(storage, bucketName, cryptoIOProvider, GcsClientSettings.DEFAULT_WRITE_BUFFER_SIZE);
        }

        public GcsStorageIO(final Storage storage,
                            final String bucketName,
                            final CryptoIOProvider cryptoIOProvider,
                            final int writeBufferSize) {
            this.storage = storage;
            this.bucketName = bucketName;
            this.cryptoIOProvider = cryptoIOProvider;
            this.writeBufferSize = writeBufferSize;
        }

        @Override
        public boolean exists(final String blobName) throws IOException {
            try {
                final BlobId blobId = BlobId.of(bucketName, blobName);
                final Blob blob = Permissions.doPrivileged(() -> storage.get(blobId));
                return blob != null;
            } catch (final Exception e) {
                throw new BlobStoreException("Failed to check if blob [" + blobName + "] exists", e);
            }
        }

        @Override
        public InputStream read(final String blobName) throws IOException {
            return Permissions.doPrivileged(() -> {
                try {
                    final int maxAttempts = storage.getOptions().getRetrySettings().getMaxAttempts();
                    final BlobId blobId = BlobId.of(bucketName, blobName);
                    final var channel = storage.reader(blobId);
                    channel.setChunkSize(READ_BUFFER_SIZE);
                    final var reader = new GcsRetryableReadChannel(channel, blobId, maxAttempts);
                    return cryptoIOProvider.decryptAndDecompress(Channels.newInputStream(reader));
                } catch (final StorageException e) {
                    throw new IOException("Failed to read blob [" + blobName + "]");
                }
            });
        }

        @Override
        public InputStream read(final String blobName, final long position, final long length) throws IOException {
            if (cryptoIOProvider != CryptoIOProvider.NO_OP_CRYPTO_PROVIDER) {
                final var in = read(blobName);
                try {
                    in.skipNBytes(position);
                } catch (final IOException e) {
                    in.close();
                    throw e;
                }
                return ByteStreams.limit(in, length);
            }
            return Permissions.doPrivileged(() -> {
                try {
                    final int maxAttempts = storage.getOptions().getRetrySettings().getMaxAttempts();
                    final BlobId blobId = BlobId.of(bucketName, blobName);
                    final var channel = storage.reader(blobId);
                    channel.seek(position);
                    // Without an end offset the client requests the rest of the blob.
                    channel.limit(position + length);
                    if (length > 0) {
                        channel.setChunkSize((int) Math.min(length, READ_BUFFER_SIZE));
                    }
                    final var reader = new GcsRetryableReadChannel(channel, blobId, maxAttempts);
                    return ByteStreams.limit(Channels.newInputStream(reader), length);
                } catch (final StorageException e) {
                    throw new IOException("Failed to read blob [" + blobName + "] at position " + position, e);
                }
            });
        }

        @Override
        public void write(final String blobName,
                          final InputStream inputStream,
                          final long blobSize,
                          final boolean failIfAlreadyExists) throws IOException {

            // We retry 410 GONE errors to cover the unlikely but possible scenario where a resumable 
            // upload session becomes broken and needs to be restarted from scratch. Given how unlikely 
            // a 410 error should be according to SLAs we retry only twice.
            assert inputStream.markSupported();
            inputStream.mark(Integer.MAX_VALUE);

            StorageException storageException = null;
            final var blobInfo = BlobInfo.newBuilder(bucketName, blobName).build();
            final var writeOptions = failIfAlreadyExists
                    ? new Storage.BlobWriteOption[]{Storage.BlobWriteOption.doesNotExist()}
                    : new Storage.BlobWriteOption[0];

            // GCS will retry individual chunk uploads however when the retries are exhausted, the 
            // whole upload won't be retried anymore. Adding at least max attempts to retry the whole
            // upload from scratch.
            final int maxAttempts = storage.getOptions().getRetrySettings().getMaxAttempts();
            for (int retry = 0; retry < maxAttempts; ++retry) {
                try {
                    LOGGER.debug("Resumable upload session for blob {}, attempt #{}/{}", blobInfo, retry, maxAttempts);
                    
                    Permissions.doPrivileged(() -> {
                        final var writeChannel = storage.writer(blobInfo, writeOptions);
                        if (blobSize > 0) {
                            writeChannel.setChunkSize((int) Math.min(blobSize, writeBufferSize));
                        }
                        cryptoIOProvider.compressAndEncrypt(
                                inputStream,
                                Channels.newOutputStream(new WritableByteChannel() {
                                    @Override
                                    public int write(final ByteBuffer src) throws IOException {
                                        return Permissions.doPrivileged(() -> writeChannel.write(src));
                                    }
    
                                    @Override
                                    public boolean isOpen() {
                                        return writeChannel.isOpen();
                                    }
    
                                    @Override
                                    public void close() throws IOException {
                                        Permissions.doPrivileged(writeChannel::close);
                                    }
                                })
                        );
                    });
                    
                    // Success, no more retries needed
                    return;
                } catch (final StorageException ex) {
                    final int errorCode = ex.getCode();

                    if (errorCode == HTTP_GONE) {
                        LOGGER.warn("Retrying broken resumable upload session for blob {}, errorCode {}", 
                            blobInfo.getName(), errorCode, ex);
                        storageException = ExceptionsHelper.useOrSuppress(storageException, ex);
                        inputStream.reset();
                        continue;
                    } else if (failIfAlreadyExists && errorCode == HTTP_PRECON_FAILED) {
                        throw new FileAlreadyExistsException(blobInfo.getBlobId().getName(), null, ex.getMessage());
                    } else if (ex.isRetryable() /* safe to retry the operation that caused this exception */) {
                        LOGGER.warn("Retrying broken resumable upload session for blob {}, retryable failure", 
                            blobInfo.getName(), ex);
                        storageException = ExceptionsHelper.useOrSuppress(storageException, ex);
                        inputStream.reset();
                        continue;
                    }

                    if (storageException != null) {
                        ex.addSuppressed(storageException);
                    }
                    
                    throw ex;
                }
            }

            assert storageException != null;
            throw storageException;
        }

        @Override
        public Tuple<Integer, Long> deleteDirectories(final String path) throws IOException {
            try {
                var page =
                        Permissions.doPrivileged(() -> getBucket().list(Storage.BlobListOption.prefix(path)));
                var deletedBlobs = 0;
                var deletedBytes = 0L;
                do {
                    final var blobsToDeleteBuilder = ImmutableList.<String>builder();
                    for (final var blob : page.getValues()) {
                        deletedBytes += blob.getSize();
                        blobsToDeleteBuilder.add(blob.getName());
                    }
                    final var blobsToDelete = blobsToDeleteBuilder.build();
                    deleteFiles(blobsToDelete, true);
                    deletedBlobs += blobsToDelete.size();
                    page = page.getNextPage();
                } while (Objects.nonNull(page));
                return Tuple.tuple(deletedBlobs, deletedBytes);
            } catch (final StorageException e) {
                throw new IOException("Filed to delete blobs by [" + path + "]", e);
            }
        }

        @Override
        public void deleteFiles(final List<String> blobNames, final boolean ignoreIfNotExists) throws IOException {
            Permissions.doPrivileged(() -> {
                try {
                    final var storageBatch = storage.batch();
                    final var storageExceptionHandler = new AtomicReference<StorageException>();
                    blobNames.forEach(name ->
                            storageBatch
                                    .delete(BlobId.of(bucketName, name))
                                    .notify(new BatchResult.Callback<>() {
                                        @Override
                                        public void success(final Boolean result) {
                                        }

                                        @Override
                                        public void error(final StorageException exception) {
                                            LOGGER.warn("Couldn't delete blob: {}", name, exception);
                                            if (!storageExceptionHandler.compareAndSet(null, exception)) {
                                                storageExceptionHandler.get().addSuppressed(exception);
                                            }
                                        }

                                    })
                    );
                    storageBatch.submit();
                    if (Objects.nonNull(storageExceptionHandler.get())) {
                        throw storageExceptionHandler.get();
                    }
                } catch (final StorageException e) {
                    throw new IOException("Filed to delete blobs [" + blobNames + "]", e);
                }
            });
        }

        @Override
        public List<String> listDirectories(final String path) throws IOException {
            try {
                final var listBuilder = ImmutableList.<String>builder();
                for (final var blob : bucketBlobsIterator(path)) {
                    if (blob.isDirectory()) {
                        listBuilder.add(
                                blob.getName()
                                        .substring(path.length(), blob.getName().length() - 1)
                        );
                    }
                }
                return listBuilder.build();
            } catch (final StorageException e) {
                throw new IOException("Filed to get list of directories by [" + path + "]", e);
            }
        }

        @Override
        public Map<String, Long> listFiles(final String path, final String prefix) throws IOException {
            try {
                final var mapBuilder =
                        ImmutableMap.<String, Long>builder();
                for (final var blob : bucketBlobsIterator(path + prefix)) {
                    if (!blob.isDirectory()) {
                        final var fileName = blob.getName().substring(path.length());
                        mapBuilder.put(fileName, blob.getSize());
                    }
                }
                return mapBuilder.build();
            } catch (final StorageException e) {
                throw new IOException("Filed to get list of files by path [" + path + "] "
                        + "and prefix [" + prefix + "]", e);
            }
        }

        private Bucket getBucket() {
            return storage.get(bucketName);
        }

        private Iterable<Blob> bucketBlobsIterator(final String path) throws IOException {
            return Permissions.doPrivileged(() -> getBucket()
                    .list(
                            Storage.BlobListOption.currentDirectory(),
                            Storage.BlobListOption.prefix(path)
                    ).iterateAll());
        }
    }

}
